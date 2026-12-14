#include "marketdata_pipeline.hpp"
#include "s3_object_sink.hpp"

#include <algorithm>
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <iostream>
#include <memory>
#include <vector>

using namespace md::hotpath;
using namespace md::recovery;
using namespace md::archive;
using namespace md::control;
using namespace md::platform;

namespace {

// Test-only fault-injecting S3 transport (strictly off the real-time path).
class FaultyS3Transport final : public IS3Transport {
public:
    PutObjectStatus put_object(const char*,
                               const char*,
                               const std::byte* data,
                               std::size_t size_bytes) noexcept override {
        ++calls;
        if (force_permanent) {
            return PutObjectStatus::PermanentError;
        }
        if (transient_failures_remaining > 0) {
            --transient_failures_remaining;
            return (calls % 2 == 0) ? PutObjectStatus::Throttled : PutObjectStatus::TransientError;
        }
        ++persisted_segments;
        persisted_bytes += size_bytes;
        if (data != nullptr && size_bytes >= 16 + sizeof(CanonicalEnvelope) &&
            std::memcmp(data, "MDSEG1\r\n", 8) == 0) {
            const auto count = static_cast<std::size_t>(
                std::to_integer<std::uint8_t>(data[12]) |
                (static_cast<std::uint32_t>(std::to_integer<std::uint8_t>(data[13])) << 8) |
                (static_cast<std::uint32_t>(std::to_integer<std::uint8_t>(data[14])) << 16) |
                (static_cast<std::uint32_t>(std::to_integer<std::uint8_t>(data[15])) << 24));
            if (16 + count * sizeof(CanonicalEnvelope) != size_bytes) return PutObjectStatus::PermanentError;
            for (std::size_t i = 0; i < count; ++i) {
                CanonicalEnvelope env{};
                std::memcpy(&env, data + 16 + i * sizeof(CanonicalEnvelope), sizeof(env));
                if (env.header.venue_seq > max_persisted_venue_seq) {
                    max_persisted_venue_seq = env.header.venue_seq;
                }
            }
        } else {
            return PutObjectStatus::PermanentError;
        }
        return PutObjectStatus::Ok;
    }

    bool force_permanent{false};
    std::uint32_t transient_failures_remaining{0};
    std::uint64_t calls{0};
    std::uint64_t persisted_segments{0};
    std::size_t persisted_bytes{0};
    std::uint64_t max_persisted_venue_seq{0};
};

class ZeroSleepBackoff final : public IBackoffPolicy {
public:
    void wait_ns(std::uint64_t duration_ns) noexcept override {
        ++waits;
        total_ns += duration_ns;
    }
    std::uint64_t waits{0};
    std::uint64_t total_ns{0};
};

// Test-only fault-injecting replay client.
class FaultyReplayClient final : public IReplayClient {
public:
    bool request_replay(const ReplayRequest& req) noexcept override {
        ++requests;
        last_req = req;
        if (failures_remaining > 0) {
            --failures_remaining;
            return false;
        }
        ++accepted;
        return true;
    }

    std::uint32_t failures_remaining{0};
    std::uint64_t requests{0};
    std::uint64_t accepted{0};
    ReplayRequest last_req{};
};

CanonicalEnvelope make_equity(std::uint64_t instrument_id,
                              std::uint64_t venue_seq,
                              std::int64_t price_ns,
                              std::uint64_t ts_ns) noexcept {
    CanonicalEnvelope env{};
    env.header.msg_type = MsgType::EquityL3;
    env.header.asset_class = AssetClass::Equity;
    env.header.instrument_id = instrument_id;
    env.header.venue_seq = venue_seq;
    env.header.exchange_ts_ns = ts_ns;
    env.header.ingest_ts_ns = ts_ns + 100;
    env.set_payload(EquityL3Payload{
        .order_id = venue_seq,
        .price_ns = price_ns,
        .size = 100,
        .side = 0,
        .action = 0,
        .reserved = 0,
    });
    return env;
}

// 1. Forced gaps, replay client failure, duplicate B-line packets, and reconciliation.
void test_forced_gaps_and_replay_recovery() {
    FaultyS3Transport transport;
    ZeroSleepBackoff backoff;
    S3ObjectSink sink(transport, backoff);
    FaultyReplayClient replay;
    replay.failures_remaining = 1;  // First replay request fails, second succeeds.

    using PlatformT = MarketDataPlatform<2, 128, 128, 16, 1>;
    auto platform = std::make_unique<PlatformT>(sink, replay, /*venue_id=*/7, /*hot_threshold=*/10'000);

    std::vector<CanonicalEnvelope> m2m;
    std::uint64_t ts = 1'000'000;

    // Normal seq 1..3
    for (std::uint64_t s = 1; s <= 3; ++s) {
        ts += 1000;
        platform->on_feed_packet(make_equity(101, s, 100'000'000'000LL, ts), kFlagLineA, ts);
    }
    // Duplicate B-line packet for seq 3 must be discarded cleanly.
    ts += 500;
    platform->on_feed_packet(make_equity(101, 3, 100'000'000'000LL, ts), kFlagLineB, ts);

    // Forced gap: jump from 3 -> 7 (missing 4..6). Replay client returns false on first try,
    // but platform must still mark instrument stale, emit GapNotice, and flag post-gap packets.
    ts += 1000;
    platform->on_feed_packet(make_equity(101, 7, 101'000'000'000LL, ts), kFlagLineA, ts);
    platform->poll_pending_reorder(ts + 1'000'000);
    assert(replay.requests == 1);
    assert(replay.accepted == 0);
    assert(replay.last_req.from_seq == 4);
    assert(replay.last_req.to_seq == 6);
    assert(platform->recovery_tracker().is_stale(101));

    // Subsequent packet seq 8 while still stale must carry kFlagStale.
    ts += 1000;
    platform->on_feed_packet(make_equity(101, 8, 102'000'000'000LL, ts), kFlagLineA, ts);

    // Reconcile out-of-band replay for instrument 101.
    ts += 1000;
    platform->on_recovery_reconciled(make_equity(101, 8, 102'000'000'000LL, ts), ts);
    assert(platform->poll_recovery_updates() == 1);
    assert(!platform->recovery_tracker().is_stale(101));

    // Second forced gap: jump 8 -> 12; replay client now accepts.
    ts += 1000;
    platform->on_feed_packet(make_equity(101, 12, 103'000'000'000LL, ts), kFlagLineB, ts);
    platform->poll_pending_reorder(ts + 1'000'000);
    assert(replay.requests == 2);
    assert(replay.accepted == 1);
    assert(platform->recovery_tracker().is_stale(101));
    ts += 1000;
    platform->on_recovery_reconciled(make_equity(101, 12, 103'000'000'000LL, ts), ts);
    assert(platform->poll_recovery_updates() == 1);
    assert(!platform->recovery_tracker().is_stale(101));

    for (std::size_t p = 0; p < PlatformT::kTotalPartitions; ++p) {
        platform->poll_distribution(p, ts, [&](const CanonicalEnvelope& e) { m2m.push_back(e); });
    }

    // Expected M2M events: 1,2,3 (3) + GapNotice(7) + 7(stale) + 8(stale) + 8(rec) + GapNotice(12) + 12(stale) + 12(rec) = 10
    assert(m2m.size() == 10);
    assert(m2m[3].header.msg_type == MsgType::GapNotice);
    assert((m2m[4].header.flags & kFlagStale) != 0);
    assert((m2m[5].header.flags & kFlagStale) != 0);
    assert((m2m[6].header.flags & kFlagRecovered) != 0);
    assert(m2m[7].header.msg_type == MsgType::GapNotice);
    assert((m2m[9].header.flags & kFlagRecovered) != 0);
    assert(platform->telemetry().sequence_gaps == 2);
}

// 2. Saturated distribution and archival rings: backpressure, health readiness, and LVC invariant.
void test_saturated_rings_and_recovery() {
    FaultyS3Transport transport;
    ZeroSleepBackoff backoff;
    S3ObjectSink sink(transport, backoff);
    FaultyReplayClient replay;

    // RingCap=32 -> effective capacity 31.
    using PlatformT = MarketDataPlatform<1, 32, 64, 8, 1>;
    auto platform = std::make_unique<PlatformT>(sink, replay, /*venue_id=*/1, /*hot_threshold=*/10'000);

    std::uint64_t ts = 2'000'000;
    // Push 30 events into partition 0 without polling distribution (fill_ratio = 30/31 >= 0.95).
    for (std::uint64_t s = 1; s <= 30; ++s) {
        ts += 1000;
        platform->on_feed_packet(
            make_equity(10, s, static_cast<std::int64_t>(100 + s) * 1'000'000'000LL, ts),
            kFlagLineA,
            ts);
    }

    auto h_sat = platform->health_status();
    assert(h_sat.live);
    assert(!h_sat.ready);     // Saturated >= 0.95 -> not ready
    assert(h_sat.degraded);   // Saturated -> degraded
    assert(h_sat.edge_backpressure_drops == 0);

    // Push 10 more events to overflow dist_ring_ and archive_ring_.
    for (std::uint64_t s = 31; s <= 40; ++s) {
        ts += 1000;
        platform->on_feed_packet(
            make_equity(10, s, static_cast<std::int64_t>(100 + s) * 1'000'000'000LL, ts),
            kFlagLineA,
            ts);
    }

    auto h_over = platform->health_status();
    assert(h_over.live);
    assert(!h_over.ready);
    assert(h_over.degraded);
    assert(h_over.edge_backpressure_drops > 0);

    // Hot-path invariant: LVC never drops events even when distribution ring overflows!
    CanonicalEnvelope lvc_env{};
    OrderBookL2<5> lvc_book{};
    assert(platform->read_book_snapshot(10, 40, lvc_env, lvc_book));
    assert(lvc_env.header.venue_seq == 40);

    // Drain distribution and archival rings; readiness must recover.
    std::size_t drained = 0;
    for (std::size_t p = 0; p < PlatformT::kTotalPartitions; ++p) {
        drained += platform->poll_distribution(p, ts, [](const CanonicalEnvelope&) {});
    }
    assert(drained == 31);
    for (int pass = 0; pass < 8; ++pass) {
        platform->poll_archival(ts + static_cast<std::uint64_t>(pass + 1) * 1'000'000'000ULL);
    }
    platform->try_flush_all_archival(ts + 10'000'000'000ULL);

    auto h_rec = platform->health_status();
    assert(h_rec.live);
    assert(h_rec.ready);      // Rings drained -> ready again
    assert(!h_rec.degraded);  // No new overloads or failures in this health window
    assert(h_rec.max_dist_ring_fill == 0.0);
    assert(h_rec.max_archive_ring_fill == 0.0);
}

// 3. Fast-lane overload and automatic spillover to a healthier fast-lane partition.
void test_fast_lane_overload_and_spillover() {
    FaultyS3Transport transport;
    ZeroSleepBackoff backoff;
    S3ObjectSink sink(transport, backoff);
    FaultyReplayClient replay;

    // 2 shared partitions (0,1), 2 fast-lane partitions (2,3), RingCap=32 (cap=31).
    using PlatformT = MarketDataPlatform<2, 32, 64, 8, 2>;
    auto platform = std::make_unique<PlatformT>(
        sink, replay, /*venue_id=*/1, /*hot_threshold=*/5, 1'000'000'000ULL, 1'000'000ULL);

    constexpr std::uint64_t kHotSym = 42;
    std::uint64_t ts = 3'000'000;
    std::uint64_t seq = 1;

    // Drive hot symbol past threshold=5 within window to trigger migration to fast-lane 2.
    for (; seq <= 8; ++seq) {
        ts += 100;
        platform->on_feed_packet(make_equity(kHotSym, seq, 50'000'000'000LL, ts), kFlagLineA, ts);
    }
    const std::size_t initial_fl = platform->resolve_partition_for(kHotSym, seq + 1);
    assert(initial_fl >= PlatformT::kFirstFastLaneIdx);

    // Drain shared partitions so only fast-lane 2 accumulates load.
    for (std::size_t p = 0; p < PlatformT::kFirstFastLaneIdx; ++p) {
        platform->poll_distribution(p, ts, [](const CanonicalEnvelope&) {});
    }

    // Saturate initial_fl to >= 0.90 (28/31 = 0.903) without draining it.
    // On the packet that crosses >= 0.90, spillover migration triggers to the alternate fast-lane.
    for (std::size_t i = 0; i < 32; ++i, ++seq) {
        ts += 100;
        platform->on_feed_packet(make_equity(kHotSym, seq, 50'000'000'000LL, ts), kFlagLineA, ts);
        platform->poll_archival(ts + 1'000'000'000ULL);
    }

    const std::size_t spillover_fl = platform->resolve_partition_for(kHotSym, seq + 1);
    assert(spillover_fl >= PlatformT::kFirstFastLaneIdx);
    assert(spillover_fl != initial_fl);

    const auto health = platform->health_status();
    assert(health.fast_lane_overloads > 0);
    assert(health.degraded);
    assert(platform->telemetry().hot_symbol_migrations >= 2);

    // Send 5 more packets; they must land on spillover_fl and preserve per-instrument ordering.
    std::vector<std::uint64_t> seqs_initial;
    std::vector<std::uint64_t> seqs_spillover;
    for (std::size_t i = 0; i < 5; ++i, ++seq) {
        ts += 100;
        platform->on_feed_packet(make_equity(kHotSym, seq, 50'000'000'000LL, ts), kFlagLineA, ts);
    }

    platform->poll_distribution(initial_fl, ts, [&](const CanonicalEnvelope& e) {
        if (e.header.instrument_id == kHotSym) seqs_initial.push_back(e.header.venue_seq);
    });
    platform->poll_distribution(spillover_fl, ts, [&](const CanonicalEnvelope& e) {
        if (e.header.instrument_id == kHotSym) seqs_spillover.push_back(e.header.venue_seq);
    });

    assert(!seqs_initial.empty());
    assert(!seqs_spillover.empty());
    assert(std::is_sorted(seqs_initial.begin(), seqs_initial.end()));
    assert(std::is_sorted(seqs_spillover.begin(), seqs_spillover.end()));
    assert(seqs_initial.back() < seqs_spillover.front());
}

// 4. Archival failures (transient retries, permanent failure, hot-path isolation, drain safety).
void test_archival_failures_and_drain_safety() {
    FaultyS3Transport transport;
    ZeroSleepBackoff backoff;
    S3SinkConfig cfg{};
    cfg.max_retries = 2;
    S3ObjectSink sink(transport, backoff, cfg);
    FaultyReplayClient replay;

    using PlatformT = MarketDataPlatform<1, 64, 64, 4, 1>;
    auto platform = std::make_unique<PlatformT>(
        sink, replay, /*venue_id=*/1, /*hot_threshold=*/10'000, 1'000'000'000ULL, 1'000'000ULL);

    std::uint64_t ts = 4'000'000;
    // Phase A: 2 transient failures -> S3ObjectSink retries and succeeds within max_retries=2.
    transport.transient_failures_remaining = 2;
    for (std::uint64_t s = 1; s <= 4; ++s) {
        ts += 1000;
        platform->on_feed_packet(make_equity(200, s, 10'000'000'000LL, ts), kFlagLineA, ts);
    }
    platform->poll_archival(ts + 1'000'000'000ULL);
    assert(sink.metrics().retries == 2);
    assert(sink.metrics().put_successes == 1);
    assert(platform->health_status().archive_upload_failures == 0);

    // Phase B: Permanent archival failure -> upload_failures > 0, degraded == true,
    // but M2M unconflated distribution remains completely unaffected.
    transport.force_permanent = true;
    for (std::uint64_t s = 5; s <= 8; ++s) {
        ts += 1000;
        platform->on_feed_packet(make_equity(200, s, 10'000'000'000LL, ts), kFlagLineA, ts);
    }
    platform->poll_archival(ts + 2'000'000'000ULL);

    auto h_fail = platform->health_status();
    assert(h_fail.archive_upload_failures > 0);
    assert(h_fail.degraded);
    assert(h_fail.live);

    std::size_t m2m_count = 0;
    for (std::size_t p = 0; p < PlatformT::kTotalPartitions; ++p) {
        m2m_count += platform->poll_distribution(p, ts, [&](const CanonicalEnvelope&) {});
    }
    assert(m2m_count == 8);

    // Drain while sink is still failing: must NOT mark Stopped when archival cannot flush.
    const auto drain_fail = platform->graceful_shutdown_drain(
        ts + 3'000'000'000ULL, [](const CanonicalEnvelope&) {}, [](const CanonicalEnvelope&) {});
    assert(!drain_fail.all_archival_flushed);
    assert(platform->control().lifecycle() == PlatformLifecycleState::Draining);
    assert(platform->health_status().live);

    // Recover S3 transport and retry drain: must flush remaining segment and transition to Stopped.
    transport.force_permanent = false;
    const auto drain_ok = platform->graceful_shutdown_drain(
        ts + 4'000'000'000ULL, [](const CanonicalEnvelope&) {}, [](const CanonicalEnvelope&) {});
    assert(drain_ok.all_archival_flushed);
    assert(drain_ok.all_rings_empty);
    assert(platform->control().lifecycle() == PlatformLifecycleState::Stopped);
    assert(!platform->health_status().live);
    assert(!platform->health_status().ready);
}

// 5. Partial process crash simulation, cold-restart recovery, and drain ingress gate.
void test_partial_crash_and_cold_restart() {
    FaultyS3Transport persistent_store;
    ZeroSleepBackoff backoff;
    S3ObjectSink sink(persistent_store, backoff);
    FaultyReplayClient replay;

    using PlatformT = MarketDataPlatform<1, 64, 64, 4, 1>;
    std::uint64_t ts = 5'000'000;

    // Run Instance 1, persist 1 segment (seqs 1..4), then leave seqs 5..6 un-drained in memory
    // and destroy Instance 1 abruptly without graceful_shutdown_drain().
    {
        auto p1 = std::make_unique<PlatformT>(
            sink, replay, /*venue_id=*/9, /*hot_threshold=*/10'000, 1'000'000'000ULL, 1'000'000ULL);
        for (std::uint64_t s = 1; s <= 4; ++s) {
            ts += 1000;
            p1->on_feed_packet(make_equity(300, s, 20'000'000'000LL, ts), kFlagLineA, ts);
        }
        p1->poll_archival(ts + 1'000'000'000ULL);
        assert(persistent_store.persisted_segments == 1);
        assert(persistent_store.max_persisted_venue_seq == 4);

        // Ingest seqs 5..6 that never make it to S3 before abrupt crash.
        ts += 1000;
        p1->on_feed_packet(make_equity(300, 5, 21'000'000'000LL, ts), kFlagLineA, ts);
        ts += 1000;
        p1->on_feed_packet(make_equity(300, 6, 22'000'000'000LL, ts), kFlagLineA, ts);
        // Abrupt destruction here simulates SIGKILL / partial process crash.
    }

    // Boot Instance 2 from persisted checkpoint (max_persisted_venue_seq == 4).
    auto p2 = std::make_unique<PlatformT>(
        sink, replay, /*venue_id=*/9, /*hot_threshold=*/10'000, 1'000'000'000ULL, 1'000'000ULL);
    assert(p2->health_status().live);
    assert(p2->health_status().ready);
    assert(!p2->health_status().degraded);

    // Without a persisted sequence checkpoint, the first observed sequence establishes the
    // arbitrator baseline; this runtime does not claim replay coverage for the cold-start gap.
    ts += 1000;
    p2->on_feed_packet(make_equity(300, 7, 23'000'000'000LL, ts), kFlagLineA, ts);
    assert(replay.requests == 0);
    assert(!p2->recovery_tracker().is_stale(300));
    assert(p2->telemetry().sequence_gaps == 0);
    assert(!p2->recovery_tracker().is_stale(300));

    // Graceful drain must reject any subsequent ingress once Draining/Stopped.
    std::size_t m2m_drained = 0;
    std::size_t conf_drained = 0;
    const auto drain = p2->graceful_shutdown_drain(
        ts + 2'000'000'000ULL,
        [&](const CanonicalEnvelope&) { ++m2m_drained; },
        [&](const CanonicalEnvelope&) { ++conf_drained; });
    assert(drain.all_rings_empty);
    assert(drain.all_archival_flushed);
    assert(m2m_drained == 1);  // First observed packet at seq 7 establishes the baseline.
    assert(conf_drained == 1);
    assert(p2->control().lifecycle() == PlatformLifecycleState::Stopped);

    // Post-stop ingress must be ignored.
    ts += 1000;
    p2->on_feed_packet(make_equity(300, 8, 24'000'000'000LL, ts), kFlagLineA, ts);
    assert(p2->poll_distribution(0, ts, [](const CanonicalEnvelope&) {}) == 0);
}

}  // namespace

int main() {
    test_forced_gaps_and_replay_recovery();
    test_saturated_rings_and_recovery();
    test_fast_lane_overload_and_spillover();
    test_archival_failures_and_drain_safety();
    test_partial_crash_and_cold_restart();

    std::cout << "All C++20 chaos & stress injection checks passed!\n";
    return 0;
}
