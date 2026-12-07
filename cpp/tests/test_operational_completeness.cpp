#include "marketdata_pipeline.hpp"

#include <cassert>
#include <iostream>
#include <vector>

using namespace md::hotpath;
using namespace md::archive;
using namespace md::recovery;
using namespace md::control;
using namespace md::platform;

namespace {

class MockSink final : public IObjectSink {
public:
    bool put_segment(std::uint64_t, const std::byte*, std::size_t size_bytes) noexcept override {
        ++segments;
        bytes += size_bytes;
        return true;
    }
    std::uint64_t segments{0};
    std::size_t bytes{0};
};

class MockReplay final : public IReplayClient {
public:
    bool request_replay(const ReplayRequest& request) noexcept override {
        ++requests;
        last_request = request;
        return true;
    }
    std::uint64_t requests{0};
    ReplayRequest last_request{};
};

CanonicalEnvelope make_tick(std::uint64_t inst,
                            std::uint64_t seq,
                            std::int64_t price_ns,
                            std::uint64_t ts_ns) {
    CanonicalEnvelope env{};
    env.header.msg_type = MsgType::EquityL3;
    env.header.asset_class = AssetClass::Equity;
    env.header.instrument_id = inst;
    env.header.venue_seq = seq;
    env.header.exchange_ts_ns = ts_ns - 100;
    env.header.ingest_ts_ns = ts_ns;
    env.set_payload(EquityL3Payload{
        .order_id = seq,
        .price_ns = price_ns,
        .size = 100,
        .side = 0,
        .action = 0,
    });
    return env;
}

void test_fast_lane_overload_and_health_checks() {
    MockSink sink;
    MockReplay replay;
    // 2 shared + 2 fast-lane partitions, ring cap 8 (usable 7), hot threshold 2
    MarketDataPlatform<2, 8, 64, 2, 2> platform(sink, replay, /*venue_id=*/1, /*hot_threshold=*/2);

    const auto initial_health = platform.health_status();
    assert(initial_health.live);
    assert(initial_health.ready);
    assert(!initial_health.degraded);
    assert(initial_health.lifecycle == PlatformLifecycleState::Ready);

    // Migrate instrument 101 to a fast-lane partition (threshold = 2)
    std::uint64_t seq = 1;
    for (int i = 0; i < 3; ++i, ++seq) {
        platform.on_feed_packet(make_tick(101, seq, 100'000 + i, 10'000 + seq), kFlagLineA, 10'100 + seq);
    }
    const auto first_fl = platform.resolve_partition_for(101, seq);
    assert(first_fl >= platform.kFirstFastLaneIdx);

    // Saturate first_fl without draining -> triggers fast_lane_overload + spillover to healthier fast-lane
    for (int i = 0; i < 8; ++i, ++seq) {
        platform.on_feed_packet(make_tick(101, seq, 101'000 + i, 20'000 + seq), kFlagLineA, 20'100 + seq);
    }

    const auto overloaded_health = platform.health_status();
    assert(overloaded_health.live);
    assert(!overloaded_health.ready);     // Saturated ring marks readiness false
    assert(overloaded_health.degraded);   // Overload/backpressure marks degraded true
    assert(overloaded_health.fast_lane_overloads > 0);

    const auto spillover_fl = platform.resolve_partition_for(101, seq);
    assert(spillover_fl >= platform.kFirstFastLaneIdx);
    assert(spillover_fl != first_fl);  // Spillover moved subsequent seqs to healthier fast-lane
}

void test_graceful_shutdown_drain() {
    MockSink sink;
    MockReplay replay;
    MarketDataPlatform<2, 32, 64, 2, 1> platform(sink, replay, /*venue_id=*/1, /*hot_threshold=*/100);

    for (std::uint64_t seq = 1; seq <= 5; ++seq) {
        platform.on_feed_packet(
            make_tick(10 + seq, seq, static_cast<std::int64_t>(50'000 + seq), 1'000'000 + seq),
            kFlagLineA,
            1'000'500 + seq);
    }

    std::vector<CanonicalEnvelope> m2m_out;
    std::vector<CanonicalEnvelope> conflated_out;
    const auto report = platform.graceful_shutdown_drain(
        2'000'000'000ULL,
        [&](const CanonicalEnvelope& e) { m2m_out.push_back(e); },
        [&](const CanonicalEnvelope& e) { conflated_out.push_back(e); });

    assert(report.dist_events_drained == 5);
    assert(m2m_out.size() == 5);
    assert(report.conflated_flushed == 5);
    assert(conflated_out.size() == 5);
    assert(report.archive_events_drained == 5);
    assert(report.all_rings_empty);
    assert(report.all_archival_flushed);
    assert(sink.segments >= 3);

    const auto stopped_health = platform.health_status();
    assert(stopped_health.lifecycle == PlatformLifecycleState::Stopped);
    assert(!stopped_health.live);
    assert(!stopped_health.ready);

    // Post-shutdown ingress is safely ignored
    platform.on_feed_packet(make_tick(99, 6, 60'000, 3'000'000), kFlagLineA, 3'000'100);
    assert(platform.telemetry().archive_stats.events_consumed == 5);
}

void test_first_observed_sequence_initializes_arbitrator() {
    MockSink sink;
    MockReplay replay;
    MarketDataPlatform<2, 32, 64, 2, 1> platform(sink, replay, /*venue_id=*/1);
    platform.on_feed_packet(make_tick(77, 1000, 100'000, 1'000'000), kFlagLineA, 1'000'100);
    assert(replay.requests == 0);
    assert(platform.recovery_tracker().stale_count() == 0);
    assert(platform.telemetry().sequence_gaps == 0);
}

void test_bounded_reorder_and_large_jump_resync() {
    MockSink sink;
    MockReplay replay;
    MarketDataPlatform<2, 128, 64, 4, 1> platform(sink, replay, /*venue_id=*/1);
    std::uint64_t arrival_ns = 20'000;
    for (const std::uint64_t seq : std::array<std::uint64_t, 4>{1, 4, 2, 3}) {
        platform.on_feed_packet(make_tick(88, seq, static_cast<std::int64_t>(seq), 10'000 + seq),
                                kFlagLineA,
                                ++arrival_ns);
    }
    std::vector<std::uint64_t> forwarded;
    for (std::size_t p = 0; p < platform.kTotalPartitions; ++p) {
        (void)platform.poll_distribution(p, 30'000, [&](const CanonicalEnvelope& env) {
            if (env.header.msg_type == MsgType::EquityL3) forwarded.push_back(env.header.venue_seq);
        });
    }
    assert((forwarded == std::vector<std::uint64_t>{1, 2, 3, 4}));
    assert(platform.telemetry().sequence_gaps == 0);
    assert(replay.requests == 0);

    platform.on_feed_packet(make_tick(88, (std::uint64_t{1} << 62), 99, 40'000),
                            kFlagLineA,
                            40'100);
    assert(platform.telemetry().sequence_gaps == 0);
    platform.on_feed_packet(make_tick(88, 1, 100, 50'000), kFlagLineB, 50'100);
    assert(platform.telemetry().sequence_gaps == 0);
}

void test_sequence_gap_marks_venue_stale() {
    MockSink sink;
    MockReplay replay;
    MarketDataPlatform<2, 32, 64, 4, 1> platform(sink, replay, /*venue_id=*/1);
    platform.on_feed_packet(make_tick(22, 1, 100, 1'000), kFlagLineA, 1'100);
    platform.on_feed_packet(make_tick(33, 3, 101, 2'000), kFlagLineA, 2'100);
    platform.on_feed_packet(make_tick(44, 4, 102, 2'000'000), kFlagLineA, 2'000'100);
    assert(replay.requests == 1);
    assert(replay.last_request.instrument_id == 0);
    assert(platform.recovery_tracker().is_stale(22));
    assert(platform.recovery_tracker().is_stale(33));
    assert(platform.recovery_tracker().is_stale(44));
    platform.on_recovery_reconciled(make_tick(22, 1, 103, 3'000'000), 3'000'100);
    assert(platform.poll_recovery_updates() == 0);
    assert(platform.recovery_update_rejects() == 1);
    platform.on_recovery_reconciled(make_tick(22, 2, 104, 3'100'000), 3'100'100);
    assert(platform.poll_recovery_updates() == 1);
    assert(!platform.recovery_tracker().is_stale(22));
    assert(!platform.recovery_tracker().is_stale(33));
}

void test_recovery_snapshot_replaces_book_state() {
    MockSink sink;
    MockReplay replay;
    MarketDataPlatform<2, 32, 64, 4, 1> platform(sink, replay, /*venue_id=*/1);
    auto initial = make_tick(55, 1, 100'000, 1'000);
    auto initial_payload = initial.get_payload<EquityL3Payload>();
    initial_payload.size = 200;
    initial.set_payload(initial_payload);
    platform.on_feed_packet(initial, kFlagLineA, 1'100);
    platform.on_feed_packet(make_tick(55, 3, 101'000, 2'000), kFlagLineA, 2'100);
    platform.poll_pending_reorder(1'002'100);
    auto snapshot = make_tick(55, 3, 102'000, 3'000);
    auto snapshot_payload = snapshot.get_payload<EquityL3Payload>();
    snapshot_payload.size = 300;
    snapshot.set_payload(snapshot_payload);
    platform.on_recovery_reconciled(snapshot, 3'100);
    assert(platform.poll_recovery_updates() == 1);
    CanonicalEnvelope latest{};
    OrderBookL2<5> book{};
    assert(platform.read_book_snapshot(55, 3, latest, book));
    assert(book.bid_levels == 1);
    assert(book.bids[0].price_ns == 102'000);
    assert(book.bids[0].size == 300);
}

void test_hot_symbol_migration_hands_off_book_and_conflation_order() {
    MockSink sink;
    MockReplay replay;
    MarketDataPlatform<2, 128, 64, 4, 1> platform(sink, replay, /*venue_id=*/1,
                                                  /*hot_threshold=*/2);
    for (std::uint64_t seq = 1; seq <= 10; ++seq) {
        auto event = make_tick(66, seq, 100'000, 1'000 + seq);
        auto payload = event.get_payload<EquityL3Payload>();
        payload.size = 100;
        event.set_payload(payload);
        platform.on_feed_packet(event, kFlagLineA, 2'000 + seq);
    }
    const auto fast_lane = platform.resolve_partition_for(66, 10);
    assert(fast_lane >= platform.kFirstFastLaneIdx);
    CanonicalEnvelope latest{};
    OrderBookL2<5> book{};
    assert(platform.read_book_snapshot(66, 10, latest, book));
    assert(book.bid_levels == 1);
    assert(book.bids[0].size == 1'000);

    md::dist::ConflationEngine<8> conflator(1);
    auto newest = make_tick(66, 10, 100'000, 1'000);
    auto older = make_tick(66, 9, 90'000, 900);
    conflator.on_event(newest);
    conflator.on_event(older);
    std::uint64_t emitted_seq = 0;
    assert(conflator.flush_due(2, [&](const CanonicalEnvelope& env) {
               emitted_seq = env.header.venue_seq;
           }) == 1);
    assert(emitted_seq == 10);
}

}  // namespace

int main() {
    test_fast_lane_overload_and_health_checks();
    test_graceful_shutdown_drain();
    test_first_observed_sequence_initializes_arbitrator();
    test_bounded_reorder_and_large_jump_resync();
    test_sequence_gap_marks_venue_stale();
    test_recovery_snapshot_replaces_book_state();
    test_hot_symbol_migration_hands_off_book_and_conflation_order();
    std::cout << "All C++20 operational completeness checks passed!\n";
    return 0;
}
