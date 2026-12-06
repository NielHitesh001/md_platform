#include "marketdata_hotpath.hpp"

#include <cassert>
#include <iostream>

using namespace md::hotpath;

int main() {
    // 1. Verify A/B Arbitration + Gap Detection
    ABArbitrator arb(1);
    assert(arb.on_packet(1, kFlagLineA) == ArbResult::Accepted);
    assert(arb.on_packet(1, kFlagLineB) == ArbResult::DuplicateDiscarded);
    assert(arb.on_packet(2, kFlagLineB) == ArbResult::Accepted);
    assert(arb.on_packet(4, kFlagLineA) == ArbResult::GapDetected);  // seq 3 missed
    assert(arb.gaps_detected() == 1);
    assert(arb.duplicates_discarded() == 1);

    // 2. Verify SPSC Ring Buffer + Ticker Plant Partition + LVC + Dual Path
    SpscRingBuffer<CanonicalEnvelope, 1024> dist_ring;
    SpscRingBuffer<CanonicalEnvelope, 1024> archive_ring;
    TickerPlantPartition<1024, 256> partition(0, dist_ring, archive_ring);

    CanonicalEnvelope env{};
    env.header.msg_type = MsgType::EquityL3;
    env.header.asset_class = AssetClass::Equity;
    env.header.instrument_id = 42;
    env.header.venue_seq = 1;
    env.header.exchange_ts_ns = 1'000'000;
    env.header.ingest_ts_ns = 1'005'000;
    env.set_payload(EquityL3Payload{
        .order_id = 999,
        .price_ns = 185'500'000'000LL,
        .size = 100,
        .side = 0,
        .action = 0,
    });

    assert(partition.process(env, 1'010'000));
    assert(partition.partition_seq() == 1);

    const auto* snap = partition.snapshot(42);
    assert(snap != nullptr);
    assert(snap->get_payload<EquityL3Payload>().price_ns == 185'500'000'000LL);

    CanonicalEnvelope out_dist{};
    CanonicalEnvelope out_arch{};
    assert(dist_ring.try_pop(out_dist));
    assert(archive_ring.try_pop(out_arch));
    assert(out_dist.header.partition_seq == 1);
    assert(out_arch.header.partition_seq == 1);
    assert(partition.latency_histogram().count() == 1);

    std::cout << "All C++20 hot-path checks passed!\n";
    return 0;
}
