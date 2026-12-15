#pragma once

#include "marketdata_hotpath.hpp"

#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>

namespace md::hotpath {

// Latency observability for timestamps known to share a local monotonic clock.
// Exchange timestamps are deliberately excluded: the runtime has no verified
// PTP mapping between exchange time and the local CLOCK_MONOTONIC domain.
class MultiHopLatencyTracker {
public:
    void record_hops(std::uint64_t exchange_ts_ns,
                     std::uint64_t fh_ingest_ts_ns,
                     std::uint64_t tp_ingest_ts_ns,
                     std::uint64_t dist_emit_ts_ns) noexcept {
        (void)exchange_ts_ns;
        (void)tp_ingest_ts_ns;
        // Only end-to-end local receive-to-distribution latency is currently
        // measured. Intermediate hop timestamps are not propagated per event.
        if (dist_emit_ts_ns >= fh_ingest_ts_ns) {
            end_to_end_.record(dist_emit_ts_ns - fh_ingest_ts_ns);
        }
    }

    [[nodiscard]] const LatencyHistogram& wire_to_fh() const noexcept { return wire_to_fh_; }
    [[nodiscard]] const LatencyHistogram& fh_to_tp() const noexcept { return fh_to_tp_; }
    [[nodiscard]] const LatencyHistogram& tp_to_dist() const noexcept { return tp_to_dist_; }
    [[nodiscard]] const LatencyHistogram& end_to_end() const noexcept { return end_to_end_; }

private:
    LatencyHistogram wire_to_fh_{};
    LatencyHistogram fh_to_tp_{};
    LatencyHistogram tp_to_dist_{};
    LatencyHistogram end_to_end_{};
};

// Real-time alerting counters for correctness invariants (gaps, A/B divergence, saturation).
// Each counter is cache-line padded to eliminate cross-core false sharing.
struct AlertCounters {
    alignas(kCacheLineSize) std::atomic<std::uint64_t> sequence_gaps{0};
    alignas(kCacheLineSize) std::atomic<std::uint64_t> ab_divergences{0};
    alignas(kCacheLineSize) std::atomic<std::uint64_t> edge_backpressure_drops{0};
    alignas(kCacheLineSize) std::atomic<std::uint64_t> hot_symbol_migrations{0};
    alignas(kCacheLineSize) std::atomic<std::uint64_t> fast_lane_overloads{0};

    void on_sequence_gap() noexcept { sequence_gaps.fetch_add(1, std::memory_order_relaxed); }
    void on_ab_divergence() noexcept { ab_divergences.fetch_add(1, std::memory_order_relaxed); }
    void on_edge_backpressure() noexcept {
        edge_backpressure_drops.fetch_add(1, std::memory_order_relaxed);
    }
    void on_migration() noexcept { hot_symbol_migrations.fetch_add(1, std::memory_order_relaxed); }
    void on_fast_lane_overload() noexcept {
        fast_lane_overloads.fetch_add(1, std::memory_order_relaxed);
    }
};

// Fixed-capacity per-symbol rate heatmap for control-plane hot-symbol detection (zero alloc).
template <std::size_t MaxSymbols>
class SymbolRateHeatmap {
public:
    struct Entry {
        std::uint64_t instrument_id{0};
        std::uint64_t window_count{0};
        std::uint64_t window_start_ns{0};
        bool occupied{false};
    };

    // Returns current window message count for instrument_id.
    std::uint64_t record(std::uint64_t instrument_id,
                         std::uint64_t now_ns,
                         std::uint64_t window_ns = 1'000'000'000ULL) noexcept {
        const auto idx = instrument_id % MaxSymbols;
        for (std::size_t i = 0; i < MaxSymbols; ++i) {
            auto& e = entries_[(idx + i) % MaxSymbols];
            if (!e.occupied || e.instrument_id == instrument_id) {
                if (!e.occupied) {
                    e.instrument_id = instrument_id;
                    e.window_start_ns = now_ns;
                    e.window_count = 1;
                    e.occupied = true;
                    return 1;
                }
                if (now_ns >= e.window_start_ns + window_ns) {
                    e.window_start_ns = now_ns;
                    e.window_count = 1;
                } else {
                    ++e.window_count;
                }
                return e.window_count;
            }
        }
        return 0;
    }

private:
    std::array<Entry, MaxSymbols> entries_{};
};

// Sequence-preserving Hot-Symbol Router.
// Supports dynamic migration of an instrument_id from a shared partition to a dedicated fast-lane
// partition without reordering or gaps:
//   1. Control plane calls `begin_migration(instrument_id, fast_lane_partition, cutoff_venue_seq)`.
//   2. Events with `venue_seq <= cutoff_venue_seq` continue to `old_partition`.
//   3. Once `old_partition` drains `cutoff_venue_seq`, it calls `complete_migration(instrument_id)`,
//      atomically switching subsequent events (`venue_seq > cutoff_venue_seq`) to `fast_lane`.
template <std::size_t MaxOverrides>
class HotSymbolRouter {
public:
    enum class RouteState : std::uint8_t {
        Default = 0,
        Migrating = 1,
        FastLane = 2,
    };

    struct OverrideSlot {
        std::uint64_t instrument_id{0};
        std::uint32_t old_partition{0};
        std::uint32_t fast_lane_partition{0};
        std::uint64_t cutoff_venue_seq{0};
        std::uint64_t handoff_partition_seq{0};
        std::atomic<RouteState> state{RouteState::Default};
        std::atomic<bool> occupied{false};
    };

    explicit HotSymbolRouter(std::size_t num_shared_partitions) noexcept
        : num_shared_(num_shared_partitions) {}

    // Called by control plane when SymbolRateHeatmap exceeds threshold.
    bool begin_migration(std::uint64_t instrument_id,
                         std::uint32_t fast_lane_partition,
                         std::uint64_t cutoff_venue_seq) noexcept {
        const auto idx = instrument_id % MaxOverrides;
        for (std::size_t i = 0; i < MaxOverrides; ++i) {
            auto& s = overrides_[(idx + i) % MaxOverrides];
            if (!s.occupied.load(std::memory_order_acquire) || s.instrument_id == instrument_id) {
                const bool was_occupied = s.occupied.load(std::memory_order_relaxed);
                auto old_p = static_cast<std::uint32_t>(route_partition(instrument_id, num_shared_));
                if (was_occupied) {
                    const auto state = s.state.load(std::memory_order_acquire);
                    if (state == RouteState::Migrating) return false;
                    if (state == RouteState::FastLane) old_p = s.fast_lane_partition;
                }
                if (old_p == fast_lane_partition) return false;
                s.instrument_id = instrument_id;
                s.old_partition = old_p;
                s.fast_lane_partition = fast_lane_partition;
                s.cutoff_venue_seq = cutoff_venue_seq;
                s.state.store(RouteState::Migrating, std::memory_order_release);
                s.occupied.store(true, std::memory_order_release);
                if (!was_occupied) {
                    active_overrides_.fetch_add(1, std::memory_order_release);
                }
                return true;
            }
        }
        return false;
    }

    // Called by old_partition right after it finishes processing cutoff_venue_seq.
    void complete_migration(std::uint64_t instrument_id,
                            std::uint64_t last_partition_seq) noexcept {
        const auto idx = instrument_id % MaxOverrides;
        for (std::size_t i = 0; i < MaxOverrides; ++i) {
            auto& s = overrides_[(idx + i) % MaxOverrides];
            if (!s.occupied.load(std::memory_order_acquire)) return;
            if (s.instrument_id == instrument_id) {
                s.handoff_partition_seq = last_partition_seq;
                s.state.store(RouteState::FastLane, std::memory_order_release);
                return;
            }
        }
    }

    // Deterministic hot-path routing decision (lock-free, zero allocation).
    // Fast-paths directly to route_partition() when no overrides are active.
    [[nodiscard]] std::size_t resolve_partition(std::uint64_t instrument_id,
                                                std::uint64_t venue_seq) const noexcept {
        if (active_overrides_.load(std::memory_order_acquire) == 0) [[likely]] {
            return route_partition(instrument_id, num_shared_);
        }
        const auto idx = instrument_id % MaxOverrides;
        for (std::size_t i = 0; i < MaxOverrides; ++i) {
            const auto& s = overrides_[(idx + i) % MaxOverrides];
            if (!s.occupied.load(std::memory_order_acquire)) {
                break;
            }
            if (s.instrument_id == instrument_id) {
                const auto st = s.state.load(std::memory_order_acquire);
                if (st == RouteState::FastLane) {
                    return s.fast_lane_partition;
                }
                if (st == RouteState::Migrating) {
                    return (venue_seq <= s.cutoff_venue_seq) ? s.old_partition
                                                             : s.fast_lane_partition;
                }
            }
        }
        return route_partition(instrument_id, num_shared_);
    }

private:
    std::size_t num_shared_;
    std::atomic<std::size_t> active_overrides_{0};
    std::array<OverrideSlot, MaxOverrides> overrides_{};
};

}  // namespace md::hotpath
