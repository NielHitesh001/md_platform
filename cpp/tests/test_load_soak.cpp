#include "load_harness.hpp"

#include <cassert>
#include <iostream>
#include <memory>

using namespace md::bench;
using namespace md::hotpath;
using namespace md::archive;
using namespace md::recovery;
using namespace md::platform;

namespace {

class CountingSink final : public IObjectSink {
public:
    bool put_segment(std::uint64_t, const std::byte*, std::size_t size_bytes) noexcept override {
        ++segments;
        bytes += size_bytes;
        return true;
    }
    std::uint64_t segments{0};
    std::size_t bytes{0};
};

class CountingReplay final : public IReplayClient {
public:
    bool request_replay(const ReplayRequest&) noexcept override {
        ++requests;
        return true;
    }
    std::uint64_t requests{0};
};

}  // namespace

int main() {
    CountingSink sink;
    CountingReplay replay;

    using PlatformT = MarketDataPlatform<2, 1024, 256, 64, 2>;
    auto platform = std::make_unique<PlatformT>(
        sink,
        replay,
        /*venue_id=*/1,
        /*hot_threshold=*/500,
        /*max_arch_bps=*/1'000'000'000ULL,
        /*max_arch_iops=*/1'000'000ULL,
        /*conflation_interval_ns=*/50'000'000ULL);

    SyntheticLoadGenerator<PlatformT> generator(*platform);
    const SyntheticWorkloadConfig cfg{
        .total_messages = 1'000'000,
        .num_instruments = 128,
        .hot_instrument_id = 42,
        .hot_symbol_pct = 25,
        .gap_every_n = 200'000,
        .duplicate_b_pct = 10,
        .drain_every_n = 256,
    };

    const auto report = generator.run(cfg);

    const std::uint64_t unique_ingested = report.messages_sent - report.duplicates_injected;
    const std::uint64_t expected_m2m =
        unique_ingested + report.gaps_injected + report.recoveries_reconciled;

    assert(report.messages_sent >= cfg.total_messages);
    assert(report.gaps_injected == 4);
    assert(replay.requests == 4);
    assert(report.recoveries_reconciled == 4);
    assert(report.m2m_events_received == expected_m2m);
    assert(report.telemetry.sequence_gaps == report.gaps_injected);
    assert(report.telemetry.hot_symbol_migrations >= 1);
    assert(report.telemetry.e2e_latency_samples == expected_m2m);
    assert(report.telemetry.archive_stats.segments_flushed > 0);
    assert(sink.segments == report.telemetry.archive_stats.segments_flushed);
    assert(report.final_health.live);
    assert(report.final_health.ready);
    assert(!report.final_health.degraded);

    std::cout << "Load/Soak passed: sent=" << report.messages_sent
              << " m2m=" << report.m2m_events_received
              << " elapsed=" << report.elapsed_sec << "s"
              << " throughput=" << static_cast<std::uint64_t>(report.throughput_msgs_per_sec)
              << " msgs/sec\n";
    return 0;
}
