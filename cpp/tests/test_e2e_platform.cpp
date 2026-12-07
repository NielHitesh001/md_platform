#include "marketdata_pipeline.hpp"

#include <cassert>
#include <iostream>
#include <vector>

using namespace md::hotpath;
using namespace md::archive;
using namespace md::dist;
using namespace md::recovery;
using namespace md::platform;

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
    bool request_replay(const ReplayRequest& req) noexcept override {
        last_req = req;
        ++calls;
        return true;
    }
    ReplayRequest last_req{};
    std::uint64_t calls{0};
};

static CanonicalEnvelope make_eq_tick(std::uint64_t inst,
                                      std::uint64_t seq,
                                      std::int64_t price_ns,
                                      std::uint64_t ts_ns) {
    CanonicalEnvelope env{};
    env.header.msg_type = MsgType::EquityL3;
    env.header.asset_class = AssetClass::Equity;
    env.header.instrument_id = inst;
    env.header.venue_seq = seq;
    env.header.exchange_ts_ns = ts_ns - 500;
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

int main() {
    MockSink sink;
    MockReplay replay;
    // 2 shared partitions + 1 fast-lane (idx 2), ring cap 64, 64 instruments, segment size 4
    MarketDataPlatform<2, 64, 64, 4> platform(sink, replay, /*venue_id=*/7, /*hot_threshold=*/3);

    // 1. Control plane configures entitlements
    const EntitlementKey m2m_key{100, 1, 7, AssetClass::Equity};
    assert(platform.control().update_entitlement(
        platform.entitlements(),
        EntitlementRule{m2m_key, DeliveryMode::UnconflatedRealTime, DepthLevel::L3}));
    assert(platform.gateway()
               .authorize_subscription(m2m_key, DeliveryMode::UnconflatedRealTime, DepthLevel::L3)
               .allowed);

    // 2. Normal ticks + A/B duplicate
    platform.on_feed_packet(make_eq_tick(42, 1, 100'000'000'000LL, 1'000'000), kFlagLineA, 1'001'000);
    platform.on_feed_packet(make_eq_tick(42, 1, 100'000'000'000LL, 1'001'000), kFlagLineB, 1'002'000);
    platform.on_feed_packet(make_eq_tick(42, 2, 101'000'000'000LL, 1'003'000), kFlagLineA, 1'004'000);

    // 3. Gap (seq 3 missed, seq 4 arrives) -> GapNotice + replay request + stale flag
    platform.on_feed_packet(make_eq_tick(42, 4, 102'000'000'000LL, 1'005'000), kFlagLineA, 1'006'000);
    platform.poll_pending_reorder(2'006'000);
    assert(replay.calls == 1);
    assert(replay.last_req.from_seq == 3);
    assert(replay.last_req.to_seq == 3);
    assert(platform.recovery_tracker().is_stale(42));

    // 4. Out-of-band recovery completes -> clears stale and emits kFlagRecovered
    platform.on_recovery_reconciled(make_eq_tick(42, 4, 102'500'000'000LL, 1'007'000), 1'008'000);
    assert(platform.poll_recovery_updates() == 1);
    assert(!platform.recovery_tracker().is_stale(42));

    // 5. Additional tick triggers hot-symbol migration (rate > threshold 3)
    platform.on_feed_packet(make_eq_tick(42, 5, 103'000'000'000LL, 1'009'000), kFlagLineA, 1'010'000);

    // 6. Drain M2M unconflated events across all partitions & flush 100ms human conflator
    std::vector<CanonicalEnvelope> m2m_events;
    for (std::size_t p = 0; p < platform.kTotalPartitions; ++p) {
        platform.poll_distribution(p, 1'011'000, [&](const CanonicalEnvelope& e) {
            m2m_events.push_back(e);
        });
    }
    assert(m2m_events.size() == 6);  // seq 1, 2, GapNotice, seq 4(stale), recovered, seq 5
    assert(m2m_events[2].header.msg_type == MsgType::GapNotice);
    assert((m2m_events[3].header.flags & kFlagStale) != 0);
    assert((m2m_events[4].header.flags & kFlagRecovered) != 0);

    std::vector<CanonicalEnvelope> human_snapshots;
    platform.conflator().flush_due(1'011'000, [&](const CanonicalEnvelope& e) {
        human_snapshots.push_back(e);
    });
    assert(human_snapshots.size() == 1);  // coalesced to 1 snapshot for instrument 42
    assert(human_snapshots[0].get_payload<EquityL3Payload>().price_ns == 103'000'000'000LL);

    // 7. Archival flush & telemetry check
    platform.poll_archival(2'000'000'000ULL);
    assert(platform.archive_agent().try_flush(3'000'000'000ULL));
    assert(sink.segments >= 1);

    const auto snap = platform.telemetry();
    assert(snap.sequence_gaps == 1);
    assert(snap.hot_symbol_migrations >= 1);
    assert(snap.e2e_latency_samples == 6);

    std::cout << "All end-to-end C++20 platform checks passed!\n";
    return 0;
}
