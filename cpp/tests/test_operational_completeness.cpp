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
    bool request_replay(const ReplayRequest&) noexcept override {
        ++requests;
        return true;
    }
    std::uint64_t requests{0};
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

}  // namespace

int main() {
    test_fast_lane_overload_and_health_checks();
    test_graceful_shutdown_drain();
    test_first_observed_sequence_initializes_arbitrator();
    std::cout << "All C++20 operational completeness checks passed!\n";
    return 0;
}
