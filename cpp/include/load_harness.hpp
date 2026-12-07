#pragma once

#include "marketdata_pipeline.hpp"

#include <chrono>
#include <cstddef>
#include <cstdint>

namespace md::bench {

struct SyntheticWorkloadConfig {
    std::uint64_t total_messages{2'000'000};
    std::uint32_t num_instruments{128};
    std::uint64_t hot_instrument_id{42};
    std::uint32_t hot_symbol_pct{25};
    std::uint64_t gap_every_n{250'000};
    std::uint32_t duplicate_b_pct{10};
    std::uint64_t drain_every_n{256};
};

struct LoadRunReport {
    std::uint64_t messages_sent{0};
    std::uint64_t duplicates_injected{0};
    std::uint64_t gaps_injected{0};
    std::uint64_t recoveries_reconciled{0};
    std::uint64_t m2m_events_received{0};
    std::uint64_t conflated_snapshots{0};
    double elapsed_sec{0.0};
    double throughput_msgs_per_sec{0.0};
    md::control::PlatformTelemetrySnapshot telemetry{};
    md::control::HealthStatus final_health{};
};

// High-fidelity zero-allocation synthetic load & soak generator.
// Drives MarketDataPlatform with hot-symbol spikes, A/B duplicates, sequence gaps,
// recovery reconciliation, M2M unconflated drain, edge conflation, and archival flush.
template <typename PlatformT>
class SyntheticLoadGenerator {
public:
    explicit SyntheticLoadGenerator(PlatformT& platform) noexcept : platform_(platform) {}

    [[nodiscard]] LoadRunReport run(const SyntheticWorkloadConfig& cfg) noexcept {
        LoadRunReport report{};
        std::uint64_t prng = 0x9E3779B97F4A7C15ULL;
        auto next_u64 = [&prng]() noexcept -> std::uint64_t {
            prng ^= prng >> 12;
            prng ^= prng << 25;
            prng ^= prng >> 27;
            return prng * 0x2545F4914F6CDD1DULL;
        };

        std::uint64_t venue_seq = 1;
        std::uint64_t sim_ns = 1'000'000'000ULL;
        std::uint64_t pending_recovery_inst = 0;
        std::uint64_t pending_recovery_seq = 0;
        std::uint64_t recovery_countdown = 0;

        const auto t_start = std::chrono::steady_clock::now();

        for (std::uint64_t i = 0; i < cfg.total_messages; ++i) {
            sim_ns += 50;
            const std::uint64_t r = next_u64();
            const std::uint64_t inst = ((r % 100) < cfg.hot_symbol_pct)
                                           ? cfg.hot_instrument_id
                                           : (1 + (r % cfg.num_instruments));

            // Inject periodic sequence gap to exercise GapNotice + replay + stale/recovery path.
            if (cfg.gap_every_n > 0 && i > 0 && (i % cfg.gap_every_n) == 0) {
                ++venue_seq;  // Skip one sequence number
                ++report.gaps_injected;
                pending_recovery_inst = inst;
                pending_recovery_seq = venue_seq;
                recovery_countdown = 8;
            }

            md::hotpath::CanonicalEnvelope env{};
            env.header.msg_type = md::hotpath::MsgType::EquityL3;
            env.header.asset_class = md::hotpath::AssetClass::Equity;
            env.header.instrument_id = inst;
            env.header.venue_seq = venue_seq;
            env.header.exchange_ts_ns = sim_ns - 20;
            env.header.ingest_ts_ns = sim_ns;
            env.set_payload(md::hotpath::EquityL3Payload{
                .order_id = venue_seq,
                .price_ns = 100'000'000'000LL + static_cast<std::int64_t>((r & 0xFFULL) * 1'000'000LL),
                .size = 100,
                .side = static_cast<std::uint8_t>(r & 1ULL),
                .action = 0,
            });

            platform_.on_feed_packet(env, md::hotpath::kFlagLineA, sim_ns + 10);
            ++report.messages_sent;

            // Optional Line B duplicate
            if ((r % 100) < cfg.duplicate_b_pct) {
                platform_.on_feed_packet(env, md::hotpath::kFlagLineB, sim_ns + 12);
                ++report.messages_sent;
                ++report.duplicates_injected;
            }

            ++venue_seq;

            if (recovery_countdown > 0 && --recovery_countdown == 0) {
                // The synthetic clock advances more slowly than a real feed. Expire
                // any held gap before delivering its replay snapshot.
                platform_.poll_pending_reorder(sim_ns + 1'000'000ULL);
                env.header.instrument_id = pending_recovery_inst;
                env.header.venue_seq = pending_recovery_seq;
                platform_.on_recovery_reconciled(env, sim_ns + 15);
                (void)platform_.poll_recovery_updates();
                ++report.recoveries_reconciled;
            }

            if ((i % cfg.drain_every_n) == 0) {
                drain_cycle(sim_ns + 20, report);
            }
        }

        // Final drain & flush
        for (int pass = 0; pass < 8; ++pass) {
            drain_cycle(sim_ns + 200'000'000ULL + static_cast<std::uint64_t>(pass) * 10'000'000ULL,
                        report);
        }
        (void)platform_.try_flush_all_archival(sim_ns + 1'000'000'000ULL);

        const auto t_end = std::chrono::steady_clock::now();
        report.elapsed_sec =
            std::chrono::duration<double>(t_end - t_start).count();
        report.throughput_msgs_per_sec =
            (report.elapsed_sec > 0.0)
                ? (static_cast<double>(report.messages_sent) / report.elapsed_sec)
                : 0.0;
        report.telemetry = platform_.telemetry();
        report.final_health = platform_.health_status();
        return report;
    }

private:
    void drain_cycle(std::uint64_t now_ns, LoadRunReport& report) noexcept {
        platform_.poll_pending_reorder(now_ns);
        for (std::size_t p = 0; p < PlatformT::kTotalPartitions; ++p) {
            report.m2m_events_received += platform_.poll_distribution(
                p, now_ns, [](const md::hotpath::CanonicalEnvelope&) noexcept {});
        }
        report.conflated_snapshots += platform_.conflator().flush_due(
            now_ns, [](const md::hotpath::CanonicalEnvelope&) noexcept {});
        platform_.poll_archival(now_ns);
    }

    PlatformT& platform_;
};

}  // namespace md::bench
