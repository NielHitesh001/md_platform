#include "marketdata_pipeline.hpp"

#include <cassert>
#include <atomic>
#include <iostream>
#include <thread>

using namespace md::hotpath;
using namespace md::archive;
using namespace md::recovery;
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
    bool request_replay(const ReplayRequest&) noexcept override { return true; }
};

CanonicalEnvelope make_l3(std::uint64_t inst,
                          std::uint64_t seq,
                          std::int64_t price_ns,
                          std::uint32_t size,
                          std::uint8_t side,
                          std::uint8_t action,
                          std::uint64_t ts_ns) {
    CanonicalEnvelope env{};
    env.header.msg_type = MsgType::EquityL3;
    env.header.asset_class = AssetClass::Equity;
    env.header.instrument_id = inst;
    env.header.venue_seq = seq;
    env.header.exchange_ts_ns = ts_ns - 200;
    env.header.ingest_ts_ns = ts_ns;
    env.set_payload(EquityL3Payload{
        .order_id = seq,
        .price_ns = price_ns,
        .size = size,
        .side = side,
        .action = action,
    });
    return env;
}

void test_numa_pinning_topology() {
    MockSink sink;
    MockReplay replay;
    // 2 shared + 2 fast-lane partitions
    MarketDataPlatform<2, 32, 64, 4, 2> platform(sink, replay);
    RecordingPinningPolicy<16> policy;

    for (std::size_t p = 0; p < platform.kTotalPartitions; ++p) {
        assert(platform.bind_partition_affinity(p, policy, /*numa_node=*/0, /*base_core=*/4));
    }
    assert(!platform.bind_partition_affinity(platform.kTotalPartitions, policy, 0, 4));
    assert(policy.applied_count() == 4);
    assert(policy.applied(0).role == ThreadRole::TickerPlantShared);
    assert(policy.applied(0).cpu_core == 4);
    assert(policy.applied(2).role == ThreadRole::TickerPlantFastLane);
    assert(policy.applied(2).cpu_core == 6);
    assert(policy.applied(3).role == ThreadRole::TickerPlantFastLane);
    assert(policy.applied(3).cpu_core == 7);
    assert(policy.applied(3).isolated_core);
}

void test_l2_l3_book_and_waitfree_snapshot() {
    md::recovery::InstrumentRecoveryTracker<1> recovery;
    recovery.mark_stale(1, 1, 2);
    recovery.mark_stale(2, 3, 4);
    assert(recovery.stale_table_overflows() == 1);

    OrderBookL2<5> tob;
    tob.apply_top_of_book(100'000, 10, 101'000, 20);
    tob.apply_top_of_book(100'000, 0, 101'000, 0);
    assert(tob.bid_levels == 0 && tob.ask_levels == 0);

    LatestValueCache<64, 5> cache;
    LatestValueCache<64, 5> other_cache;
    cache.upsert(make_l3(11, 1, 11'000, 1, 0, 0, 1'000));
    other_cache.upsert(make_l3(22, 2, 22'000, 1, 0, 0, 2'000));
    const auto first_instance = cache.get(11);
    const auto second_instance = other_cache.get(22);
    assert(first_instance && first_instance->header.instrument_id == 11);
    assert(second_instance && second_instance->header.instrument_id == 22);
    CanonicalEnvelope missing_env{};
    OrderBookL2<5> missing_book{};
    const auto contention = cache.read_snapshot(999, missing_env, missing_book);
    assert((contention == LatestValueCache<64, 5>::SnapshotReadResult::NotFound));

    // Build 3 bid levels (100, 102, 101) and 2 ask levels (105, 104)
    cache.upsert(make_l3(10, 1, 100'000, 50, 0, 0, 1000));
    cache.upsert(make_l3(10, 2, 102'000, 25, 0, 0, 1100));
    cache.upsert(make_l3(10, 3, 101'000, 40, 0, 0, 1200));
    cache.upsert(make_l3(10, 4, 102'000, 15, 0, 0, 1300));  // Aggregates at 102'000 -> size 40, orders 2
    cache.upsert(make_l3(10, 5, 105'000, 30, 1, 0, 1400));
    cache.upsert(make_l3(10, 6, 104'000, 20, 1, 0, 1500));

    // Partial execute at best ask 104'000 (size 20 -> 5), then full cancel at 101'000 bid
    cache.upsert(make_l3(10, 7, 104'000, 15, 1, 3, 1600));
    cache.upsert(make_l3(10, 8, 101'000, 40, 0, 2, 1700));

    CanonicalEnvelope snap_env{};
    OrderBookL2<5> snap_book{};
    assert(cache.try_read_snapshot(10, snap_env, snap_book));
    assert(snap_env.header.venue_seq == 8);
    assert(snap_book.bid_levels == 2);
    assert(snap_book.bids[0].price_ns == 102'000);
    assert(snap_book.bids[0].size == 40);
    assert(snap_book.bids[0].order_count == 2);
    assert(snap_book.bids[1].price_ns == 100'000);
    assert(snap_book.bids[1].size == 50);

    assert(snap_book.ask_levels == 2);
    assert(snap_book.asks[0].price_ns == 104'000);
    assert(snap_book.asks[0].size == 5);
    assert(snap_book.asks[1].price_ns == 105'000);
    assert(snap_book.asks[1].size == 30);
}

void test_concurrent_lvc_snapshot_is_race_free_and_consistent() {
    LatestValueCache<16, 5> cache;
    cache.upsert(make_l3(7, 1, 1'000, 1, 0, 0, 1'000));
    std::atomic<bool> done{false};
    std::thread reader([&]() {
        while (!done.load(std::memory_order_acquire)) {
            CanonicalEnvelope env{};
            OrderBookL2<5> book{};
            if (cache.try_read_snapshot(7, env, book)) {
                const auto payload = env.get_payload<EquityL3Payload>();
                assert(payload.order_id == env.header.venue_seq);
                assert(payload.price_ns == static_cast<std::int64_t>(env.header.venue_seq * 1'000));
            }
        }
    });
    for (std::uint64_t seq = 2; seq <= 20'000; ++seq) {
        cache.upsert(make_l3(
            7, seq, static_cast<std::int64_t>(seq * 1'000), 1, 0, 1, seq * 1'000));
    }
    done.store(true, std::memory_order_release);
    reader.join();
}

void test_lvc_capacity_overflow_is_reported() {
    LatestValueCache<2, 5> cache;
    assert(cache.upsert(make_l3(1, 1, 1'000, 1, 0, 0, 1'000)));
    assert(cache.upsert(make_l3(2, 2, 2'000, 1, 0, 0, 2'000)));
    assert(!cache.upsert(make_l3(3, 3, 3'000, 1, 0, 0, 3'000)));
}

void test_recovery_mailbox_multiple_producers_and_wraparound() {
    constexpr std::size_t kProducers = 2;
    constexpr std::size_t kUpdatesPerProducer = 500;
    constexpr std::size_t kTotal = kProducers * kUpdatesPerProducer;
    RecoveryUpdateQueue<64> queue;
    std::array<bool, kTotal + 1> seen{};
    std::array<std::thread, kProducers> producers{};
    for (std::size_t producer = 0; producer < kProducers; ++producer) {
        producers[producer] = std::thread([producer, &queue]() {
            for (std::size_t i = 0; i < kUpdatesPerProducer; ++i) {
                RecoveryUpdate update{};
                update.snapshot.header.venue_seq =
                    static_cast<std::uint64_t>(producer * kUpdatesPerProducer + i + 1);
                while (!queue.try_push(update)) std::this_thread::yield();
            }
        });
    }
    std::size_t received = 0;
    while (received < kTotal) {
        RecoveryUpdate update{};
        if (!queue.try_pop(update)) {
            std::this_thread::yield();
            continue;
        }
        const auto seq = static_cast<std::size_t>(update.snapshot.header.venue_seq);
        assert(seq > 0 && seq <= kTotal && !seen[seq]);
        seen[seq] = true;
        ++received;
    }
    for (auto& producer : producers) producer.join();
    for (std::size_t seq = 1; seq <= kTotal; ++seq) assert(seen[seq]);
}

void test_multi_fast_lane_and_edge_backpressure() {
    MockSink sink;
    MockReplay replay;
    // 2 shared + 2 fast-lane partitions, ring capacity 8 (usable 7), hot threshold 2
    MarketDataPlatform<2, 8, 64, 2, 2> platform(sink, replay, /*venue_id=*/1, /*hot_threshold=*/2);

    // Trigger hot-symbol migration for instrument 101 (seq 1..3)
    std::uint64_t seq = 1;
    for (int i = 0; i < 3; ++i, ++seq) {
        platform.on_feed_packet(
            make_l3(101, seq, 100'000 + i, 10, 0, 0, 10'000 + seq), kFlagLineA, 11'000 + seq);
    }
    const auto p101 = platform.resolve_partition_for(101, seq);
    assert(p101 >= platform.kFirstFastLaneIdx && p101 < platform.kTotalPartitions);

    // Send one more event to p101 so its load > 0, then trigger hot-symbol migration for instrument 202.
    platform.on_feed_packet(make_l3(101, seq, 100'010, 10, 0, 0, 12'000), kFlagLineA, 12'100);
    ++seq;

    for (int i = 0; i < 3; ++i, ++seq) {
        platform.on_feed_packet(
            make_l3(202, seq, 200'000 + i, 10, 0, 0, 13'000 + seq), kFlagLineA, 13'100 + seq);
    }
    const auto p202 = platform.resolve_partition_for(202, seq);
    assert(p202 >= platform.kFirstFastLaneIdx && p202 < platform.kTotalPartitions);
    assert(p202 != p101);  // Least-loaded fast-lane selection spreads hot symbols across fast-lanes.

    // Sustain load on 101 without draining dist_rings (usable cap = 7 per ring) to verify edge-only backpressure
    // even after proactive fast-lane spillover kicks in at 90% fill.
    for (int i = 0; i < 20; ++i, ++seq) {
        platform.on_feed_packet(
            make_l3(101, seq, 101'000 + i, 20, 0, 0, 20'000 + seq), kFlagLineA, 20'100 + seq);
    }
    const auto& m101 = platform.partition_metrics(p101);
    const auto& m202 = platform.partition_metrics(p202);
    assert((m101.dist_push_failures + m202.dist_push_failures) > 0);
    assert(platform.telemetry().max_dist_ring_fill > 0.9);

    // LVC + L2 book inside TickerPlantPartition must NEVER drop even when edge ring is saturated.
    CanonicalEnvelope latest_env{};
    OrderBookL2<5> latest_book{};
    assert(platform.read_book_snapshot(101, seq - 1, latest_env, latest_book));
    assert(latest_env.header.venue_seq == seq - 1);

    // Drain all archival rings and verify multi-partition flush.
    platform.poll_archival(1'000'000'000ULL);
    assert(platform.try_flush_all_archival(2'000'000'000ULL));
    assert(sink.segments >= 1);
    assert(platform.telemetry().archive_stats.events_consumed > 0);
}

}  // namespace

int main() {
    test_numa_pinning_topology();
    test_l2_l3_book_and_waitfree_snapshot();
    test_concurrent_lvc_snapshot_is_race_free_and_consistent();
    test_lvc_capacity_overflow_is_reported();
    test_recovery_mailbox_multiple_producers_and_wraparound();
    test_multi_fast_lane_and_edge_backpressure();
    std::cout << "All C++20 hot-path hardening checks passed!\n";
    return 0;
}
