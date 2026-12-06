#pragma once

#include <array>
#include <cstddef>
#include <cstdint>

namespace md::platform {

// Logical thread roles in the Ultra-Low-Latency Market Data Platform.
// Keeping hot-path roles isolated on dedicated cores (isolcpus / nohz_full)
// prevents OS scheduler jitter and L1/L2 cache eviction from cold-path tasks.
enum class ThreadRole : std::uint8_t {
    FeedHandler = 0,
    TickerPlantShared = 1,
    TickerPlantFastLane = 2,
    DistributionEdge = 3,
    ArchiveAgent = 4,
    ControlPlane = 5,
    RecoveryWorker = 6,
};

// Fixed-size NUMA & CPU pinning specification for a single thread/partition.
// Zero dynamic allocation; suitable for pre-flight topology planning and telemetry.
struct CpuAffinitySpec {
    ThreadRole role{ThreadRole::TickerPlantShared};
    std::uint32_t instance_id{0};
    std::int32_t numa_node{-1};   // -1 = unspecified / OS default
    std::int32_t cpu_core{-1};    // -1 = unpinned
    bool isolated_core{false};    // true if core is in isolcpus/nohz_full
};

// Interface for platform-specific CPU pinning & NUMA memory binding.
// Production Linux deployments implement this with pthread_setaffinity_np /
// sched_setaffinity and libnuma (numa_run_on_node / mbind) at thread startup
// (never on the hot path).
class IThreadPinningPolicy {
public:
    virtual ~IThreadPinningPolicy() = default;

    // Applies the requested CPU/NUMA affinity to the calling thread.
    // Returns true if pinning succeeded or was intentionally a no-op.
    virtual bool apply_current_thread(const CpuAffinitySpec& spec) noexcept = 0;
};

// Portable no-op / recording policy for macOS, unit tests, and dry-run topology checks.
template <std::size_t MaxTrackedThreads = 64>
class RecordingPinningPolicy final : public IThreadPinningPolicy {
public:
    bool apply_current_thread(const CpuAffinitySpec& spec) noexcept override {
        if (count_ < MaxTrackedThreads) {
            applied_[count_++] = spec;
            return true;
        }
        return false;
    }

    [[nodiscard]] std::size_t applied_count() const noexcept { return count_; }
    [[nodiscard]] const CpuAffinitySpec& applied(std::size_t idx) const noexcept {
        return applied_[idx];
    }

private:
    std::array<CpuAffinitySpec, MaxTrackedThreads> applied_{};
    std::size_t count_{0};
};

// Helper to derive deterministic, non-overlapping core assignments for
// shared + fast-lane Ticker Plant partitions within a NUMA node.
[[nodiscard]] constexpr CpuAffinitySpec make_partition_affinity(
    std::uint32_t partition_id,
    bool is_fast_lane,
    std::int32_t numa_node,
    std::int32_t base_core) noexcept {
    return CpuAffinitySpec{
        .role = is_fast_lane ? ThreadRole::TickerPlantFastLane : ThreadRole::TickerPlantShared,
        .instance_id = partition_id,
        .numa_node = numa_node,
        .cpu_core = (base_core >= 0) ? (base_core + static_cast<std::int32_t>(partition_id)) : -1,
        .isolated_core = (base_core >= 0),
    };
}

}  // namespace md::platform
