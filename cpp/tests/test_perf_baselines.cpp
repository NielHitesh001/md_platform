#include "load_harness.hpp"

#include <cassert>
#include <iostream>
#include <memory>

using namespace md::bench;
using namespace md::archive;
using namespace md::recovery;
using namespace md::platform;

namespace {

class NullSink final : public IObjectSink {
public:
    bool put_segment(std::uint64_t, const std::byte*, std::size_t) noexcept override {
        return true;
    }
};

class NullReplay final : public IReplayClient {
public:
    bool request_replay(const ReplayRequest&) noexcept override { return true; }
};

template <std::size_t Shared, std::size_t FastLane, std::size_t MaxInst>
void run_baseline(const char* label,
                  std::uint32_t num_instruments,
                  std::uint32_t hot_pct) {
    NullSink sink;
    NullReplay replay;
    using PlatformT = MarketDataPlatform<Shared, 1024, MaxInst, 64, FastLane>;
    auto platform = std::make_unique<PlatformT>(
        sink, replay, /*venue_id=*/1, /*hot_threshold=*/500,
        /*max_arch_bps=*/1'000'000'000ULL, /*max_arch_iops=*/1'000'000ULL);

    SyntheticLoadGenerator<PlatformT> gen(*platform);
    const auto rep = gen.run(SyntheticWorkloadConfig{
        .total_messages = 500'000,
        .num_instruments = num_instruments,
        .hot_instrument_id = 42,
        .hot_symbol_pct = hot_pct,
        .gap_every_n = 250'000,
        .duplicate_b_pct = 5,
        .drain_every_n = 256,
    });

    const std::uint64_t expected_m2m =
        (rep.messages_sent - rep.duplicates_injected) + rep.gaps_injected + rep.recoveries_reconciled;
    assert(rep.m2m_events_received == expected_m2m);
    assert(rep.final_health.live);
    assert(rep.final_health.ready);

    const double ns_per_msg = (rep.throughput_msgs_per_sec > 0.0)
                                  ? (1e9 / rep.throughput_msgs_per_sec)
                                  : 0.0;
    std::cout << "[Baseline " << label << "] sent=" << rep.messages_sent
              << " throughput=" << static_cast<std::uint64_t>(rep.throughput_msgs_per_sec)
              << " msgs/sec (" << ns_per_msg << " ns/msg)\n";
}

}  // namespace

int main() {
    run_baseline<2, 1, 256>("2S+1F 0%-skew", 128, 0);
    run_baseline<4, 2, 512>("4S+2F 25%-skew", 256, 25);
    run_baseline<8, 4, 1024>("8S+4F 50%-skew", 512, 50);
    std::cout << "All C++20 performance baseline checks passed!\n";
    return 0;
}
