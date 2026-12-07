#include "archive_agent.hpp"
#include "entitlements_gateway.hpp"
#include "hot_symbol_isolation.hpp"

#include <cassert>
#include <iostream>

using namespace md::hotpath;
using namespace md::archive;
using namespace md::dist;

class MockObjectSink final : public IObjectSink {
public:
    bool put_segment(std::uint64_t segment_id,
                     const std::byte*,
                     std::size_t size_bytes) noexcept override {
        last_segment_id = segment_id;
        total_bytes += size_bytes;
        ++put_calls;
        return should_succeed;
    }

    std::uint64_t last_segment_id{0};
    std::size_t total_bytes{0};
    std::uint64_t put_calls{0};
    bool should_succeed{true};
};

int main() {
    // 1. Hot-Symbol Isolation + Observability
    SymbolRateHeatmap<64> heatmap;
    for (int i = 0; i < 5; ++i) {
        assert(heatmap.record(42, 1'000'000'000ULL + static_cast<std::uint64_t>(i) * 1000) ==
               static_cast<std::uint64_t>(i + 1));
    }

    HotSymbolRouter<32> router(8);
    const std::size_t orig_part = router.resolve_partition(42, 100);
    assert(orig_part < 8);

    // Begin migration at cutoff_venue_seq = 105 -> fast-lane partition 99
    assert(router.begin_migration(42, 99, 105));
    assert(router.resolve_partition(42, 104) == orig_part);
    assert(router.resolve_partition(42, 105) == orig_part);
    assert(router.resolve_partition(42, 106) == 99);
    router.complete_migration(42, 5000);
    assert(router.resolve_partition(42, 107) == 99);

    MultiHopLatencyTracker hops;
    hops.record_hops(1'000, 2'000, 4'000, 9'000);
    assert(hops.wire_to_fh().count() == 0);
    assert(hops.fh_to_tp().count() == 0);
    assert(hops.tp_to_dist().count() == 0);
    assert(hops.end_to_end().count() == 1);
    assert(hops.end_to_end().bucket(2) == 1);
    assert(hops.end_to_end().count() == 1);

    AlertCounters alerts;
    alerts.on_sequence_gap();
    alerts.on_ab_divergence();
    assert(alerts.sequence_gaps.load() == 1);
    assert(alerts.ab_divergences.load() == 1);

    // 2. Background Upload Agent (Rate-Limited Durable Path)
    SpscRingBuffer<CanonicalEnvelope, 64> archive_ring;
    MockObjectSink sink;
    // Allow 1024 bytes/sec, 10 IOPS/sec
    BackgroundUploadAgent<64, 4> agent(archive_ring, sink, 1024, 10);

    for (std::uint64_t seq = 1; seq <= 8; ++seq) {
        CanonicalEnvelope env{};
        env.header.instrument_id = 42;
        env.header.venue_seq = seq;
        assert(archive_ring.try_push(env));
    }

    // First 4 events = 4 * 128 = 512 bytes -> fits within 1024 byte burst
    agent.poll_once(1'000'000'000ULL);
    assert(agent.telemetry().segments_flushed == 1);
    assert(sink.put_calls == 1);

    // Next 4 events = 512 bytes -> fits remaining 512 bytes burst
    agent.poll_once(1'000'001'000ULL);
    assert(agent.telemetry().segments_flushed == 2);

    // Push 4 more immediately (0 tokens left) -> must defer due to rate limit
    for (std::uint64_t seq = 9; seq <= 12; ++seq) {
        CanonicalEnvelope env{};
        env.header.instrument_id = 42;
        env.header.venue_seq = seq;
        assert(archive_ring.try_push(env));
    }
    agent.poll_once(1'000'002'000ULL);
    assert(agent.telemetry().rate_limit_deferrals == 1);
    assert(agent.telemetry().segments_flushed == 2);

    // Advance 1 second -> bucket refills -> flush succeeds
    assert(agent.try_flush(2'000'002'000ULL));
    assert(agent.telemetry().segments_flushed == 3);

    SpscRingBuffer<CanonicalEnvelope, 8> sparse_ring;
    MockObjectSink sparse_sink;
    BackgroundUploadAgent<8, 4> sparse_agent(sparse_ring, sparse_sink, 512, 10);
    CanonicalEnvelope sparse_env{};
    sparse_env.header.venue_seq = 1;
    assert(sparse_ring.try_push(sparse_env));
    sparse_agent.poll_once(10);
    assert(sparse_sink.put_calls == 0);
    sparse_agent.poll_once(1'000'000'010ULL);
    assert(sparse_sink.put_calls == 1);

    // 3. Entitlements Cache + Distribution Gateway
    EntitlementsCache<64> ent_cache;
    const EntitlementKey algo_key{
        .firm_id = 100, .user_id = 1, .venue_id = 7, .asset_class = AssetClass::Equity};
    const EntitlementKey retail_key{
        .firm_id = 200, .user_id = 2, .venue_id = 7, .asset_class = AssetClass::Equity};

    assert(ent_cache.upsert_rule(EntitlementRule{
        .key = algo_key,
        .mode = DeliveryMode::UnconflatedRealTime,
        .max_depth = DepthLevel::L3,
    }));
    assert(ent_cache.upsert_rule(EntitlementRule{
        .key = retail_key,
        .mode = DeliveryMode::Delayed,
        .max_depth = DepthLevel::L1,
    }));

    DistributionGateway<64> gateway(ent_cache);
    const auto d1 = gateway.authorize_subscription(
        algo_key, DeliveryMode::UnconflatedRealTime, DepthLevel::L3);
    assert(d1.allowed);

    const auto d2 = gateway.authorize_subscription(
        retail_key, DeliveryMode::UnconflatedRealTime, DepthLevel::L3);
    assert(!d2.allowed);
    assert(gateway.authorized_subscriptions() == 1);
    assert(gateway.denied_subscriptions() == 1);

    std::cout << "All next-component C++20 checks passed!\n";
    return 0;
}
