#pragma once

#include "archive_agent.hpp"
#include "entitlements_gateway.hpp"
#include "hot_symbol_isolation.hpp"

#include <atomic>
#include <cstdint>

namespace md::control {

enum class PlatformLifecycleState : std::uint8_t {
    Initializing = 0,
    Ready = 1,
    Draining = 2,
    Stopped = 3,
};

struct HealthStatus {
    PlatformLifecycleState lifecycle{PlatformLifecycleState::Initializing};
    bool live{false};
    bool ready{false};
    bool degraded{false};
    std::uint64_t fast_lane_overloads{0};
    std::uint64_t edge_backpressure_drops{0};
    std::uint64_t archive_upload_failures{0};
    double max_dist_ring_fill{0.0};
    double max_archive_ring_fill{0.0};
};

struct PlatformTelemetrySnapshot {
    std::uint64_t hot_symbol_threshold{0};
    std::uint64_t sequence_gaps{0};
    std::uint64_t ab_divergences{0};
    std::uint64_t hot_symbol_migrations{0};
    std::uint64_t e2e_latency_samples{0};
    md::archive::ArchiveTelemetry archive_stats{};
    double max_dist_ring_fill{0.0};
    double max_archive_ring_fill{0.0};
};

// Isolated Control-Plane interface for dynamic threshold tuning, migrations,
// entitlement updates, and telemetry inspection.
class ControlPlane {
public:
    explicit ControlPlane(std::uint64_t initial_hot_threshold = 10'000,
                          PlatformLifecycleState initial_state = PlatformLifecycleState::Ready) noexcept
        : hot_symbol_threshold_(initial_hot_threshold), lifecycle_(initial_state) {}

    void set_lifecycle(PlatformLifecycleState state) noexcept {
        lifecycle_.store(state, std::memory_order_release);
    }

    [[nodiscard]] PlatformLifecycleState lifecycle() const noexcept {
        return lifecycle_.load(std::memory_order_acquire);
    }

    [[nodiscard]] HealthStatus check_health(const md::hotpath::AlertCounters& alerts,
                                            const md::archive::ArchiveTelemetry& arch,
                                            double max_dist_fill,
                                            double max_archive_fill) const noexcept {
        const auto st = lifecycle();
        const auto fl_overloads = alerts.fast_lane_overloads.load(std::memory_order_relaxed);
        const auto edge_drops = alerts.edge_backpressure_drops.load(std::memory_order_relaxed);
        const bool saturated = (max_dist_fill >= 0.95) || (max_archive_fill >= 0.95);
        const bool degraded =
            increased_since_last(fl_overloads, last_fast_lane_overloads_) ||
            increased_since_last(edge_drops, last_edge_drops_) ||
            increased_since_last(arch.upload_failures, last_archive_failures_) || saturated;
        return HealthStatus{
            .lifecycle = st,
            .live = (st != PlatformLifecycleState::Stopped),
            .ready = (st == PlatformLifecycleState::Ready) && !saturated,
            .degraded = degraded,
            .fast_lane_overloads = fl_overloads,
            .edge_backpressure_drops = edge_drops,
            .archive_upload_failures = arch.upload_failures,
            .max_dist_ring_fill = max_dist_fill,
            .max_archive_ring_fill = max_archive_fill,
        };
    }

    void set_hot_symbol_threshold(std::uint64_t msgs_per_window) noexcept {
        hot_symbol_threshold_.store(msgs_per_window, std::memory_order_release);
    }

    [[nodiscard]] std::uint64_t hot_symbol_threshold() const noexcept {
        return hot_symbol_threshold_.load(std::memory_order_acquire);
    }

    template <std::size_t MaxOverrides>
    bool trigger_migration(md::hotpath::HotSymbolRouter<MaxOverrides>& router,
                           md::hotpath::AlertCounters& alerts,
                           std::uint64_t instrument_id,
                           std::uint32_t fast_lane_partition,
                           std::uint64_t cutoff_venue_seq) noexcept {
        if (router.begin_migration(instrument_id, fast_lane_partition, cutoff_venue_seq)) {
            alerts.on_migration();
            return true;
        }
        return false;
    }

    template <std::size_t TableSize>
    bool update_entitlement(md::dist::EntitlementsCache<TableSize>& cache,
                            const md::dist::EntitlementRule& rule) noexcept {
        return cache.upsert_rule(rule);
    }

    [[nodiscard]] PlatformTelemetrySnapshot collect_telemetry(
        const md::hotpath::AlertCounters& alerts,
        const md::hotpath::MultiHopLatencyTracker& hops,
        const md::archive::ArchiveTelemetry& arch,
        double max_dist_fill,
        double max_archive_fill) const noexcept {
        return PlatformTelemetrySnapshot{
            .hot_symbol_threshold = hot_symbol_threshold(),
            .sequence_gaps = alerts.sequence_gaps.load(std::memory_order_relaxed),
            .ab_divergences = alerts.ab_divergences.load(std::memory_order_relaxed),
            .hot_symbol_migrations = alerts.hot_symbol_migrations.load(std::memory_order_relaxed),
            .e2e_latency_samples = hops.end_to_end().count(),
            .archive_stats = arch,
            .max_dist_ring_fill = max_dist_fill,
            .max_archive_ring_fill = max_archive_fill,
        };
    }

private:
    [[nodiscard]] static bool increased_since_last(
        std::uint64_t current, std::atomic<std::uint64_t>& previous) noexcept {
        return current > previous.exchange(current, std::memory_order_relaxed);
    }

    std::atomic<std::uint64_t> hot_symbol_threshold_;
    std::atomic<PlatformLifecycleState> lifecycle_;
    mutable std::atomic<std::uint64_t> last_fast_lane_overloads_{0};
    mutable std::atomic<std::uint64_t> last_edge_drops_{0};
    mutable std::atomic<std::uint64_t> last_archive_failures_{0};
};

}  // namespace md::control
