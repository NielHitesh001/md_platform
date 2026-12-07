#pragma once

#include "marketdata_hotpath.hpp"

#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>

namespace md::dist {

enum class DeliveryMode : std::uint8_t {
    Denied = 0,
    SnapshotOnly = 1,
    Delayed = 2,
    ConflatedRealTime = 3,
    UnconflatedRealTime = 4,
};

enum class DepthLevel : std::uint8_t {
    None = 0,
    L1 = 1,
    L2 = 2,
    L3 = 3,
};

struct EntitlementKey {
    std::uint32_t firm_id{0};
    std::uint32_t user_id{0};
    std::uint16_t venue_id{0};
    md::hotpath::AssetClass asset_class{md::hotpath::AssetClass::Equity};

    [[nodiscard]] bool operator==(const EntitlementKey& other) const noexcept = default;
};

struct EntitlementRule {
    EntitlementKey key{};
    DeliveryMode mode{DeliveryMode::Denied};
    DepthLevel max_depth{DepthLevel::None};
    bool occupied{false};
};

// Wait-free read-side Entitlements Cache using double-buffered flat hash tables.
// Control plane writes to the inactive buffer and atomically flips active_idx_.
template <std::size_t TableSize>
class EntitlementsCache {
public:
    // Control-plane update (single writer): clones active table, applies rule, swaps index.
    bool upsert_rule(const EntitlementRule& rule) noexcept {
        if (!valid_rule(rule)) return false;
        const auto active = active_idx_.load(std::memory_order_relaxed);
        const auto next = static_cast<std::uint8_t>(1U - active);
        while (readers_[next].load(std::memory_order_acquire) != 0) {
            std::atomic_signal_fence(std::memory_order_seq_cst);
        }
        tables_[next] = tables_[active];

        const auto h = hash_key(rule.key) % TableSize;
        for (std::size_t i = 0; i < TableSize; ++i) {
            auto& slot = tables_[next][(h + i) % TableSize];
            if (!slot.occupied || slot.key == rule.key) {
                slot = rule;
                slot.occupied = true;
                active_idx_.store(next, std::memory_order_release);
                return true;
            }
        }
        return false;
    }

    // Hot-path / subscription-path wait-free lookup.
    [[nodiscard]] EntitlementRule lookup(const EntitlementKey& key) const noexcept {
        for (;;) {
            const auto active = active_idx_.load(std::memory_order_acquire);
            readers_[active].fetch_add(1, std::memory_order_acquire);
            if (active != active_idx_.load(std::memory_order_acquire)) {
                readers_[active].fetch_sub(1, std::memory_order_release);
                continue;
            }
            const auto& table = tables_[active];
            const auto h = hash_key(key) % TableSize;
            EntitlementRule result{.key = key, .mode = DeliveryMode::Denied,
                                   .max_depth = DepthLevel::None};
            for (std::size_t i = 0; i < TableSize; ++i) {
                const auto& slot = table[(h + i) % TableSize];
                if (!slot.occupied) break;
                if (slot.key == key) {
                    result = slot;
                    break;
                }
            }
            readers_[active].fetch_sub(1, std::memory_order_release);
            return result;
        }
    }

    [[nodiscard]] static bool valid_rule(const EntitlementRule& rule) noexcept {
        const auto mode = static_cast<std::uint8_t>(rule.mode);
        const auto depth = static_cast<std::uint8_t>(rule.max_depth);
        const auto asset = static_cast<std::uint8_t>(rule.key.asset_class);
        return mode <= static_cast<std::uint8_t>(DeliveryMode::UnconflatedRealTime) &&
               depth <= static_cast<std::uint8_t>(DepthLevel::L3) &&
               (asset == static_cast<std::uint8_t>(md::hotpath::AssetClass::Equity) ||
                asset == static_cast<std::uint8_t>(md::hotpath::AssetClass::Option) ||
                asset == static_cast<std::uint8_t>(md::hotpath::AssetClass::FixedIncome));
    }

private:
    [[nodiscard]] static std::size_t hash_key(const EntitlementKey& k) noexcept {
        std::uint64_t x = (static_cast<std::uint64_t>(k.firm_id) << 32) | k.user_id;
        x ^= (static_cast<std::uint64_t>(k.venue_id) << 16) | static_cast<std::uint8_t>(k.asset_class);
        x ^= x >> 33;
        x *= 0xff51afd7ed558ccdULL;
        return static_cast<std::size_t>(x);
    }

    std::array<std::array<EntitlementRule, TableSize>, 2> tables_{};
    std::atomic<std::uint8_t> active_idx_{0};
    mutable std::array<std::atomic<std::uint32_t>, 2> readers_{};
};

// Distribution Gateway Skeleton sitting in front of the real-time fan-out bus.
template <std::size_t TableSize>
class DistributionGateway {
public:
    explicit DistributionGateway(const EntitlementsCache<TableSize>& cache) noexcept
        : cache_(cache) {}

    struct SubscriptionDecision {
        bool allowed{false};
        DeliveryMode mode{DeliveryMode::Denied};
        DepthLevel max_depth{DepthLevel::None};
    };

    [[nodiscard]] SubscriptionDecision authorize_subscription(
        const EntitlementKey& key,
        DeliveryMode requested_mode,
        DepthLevel requested_depth) noexcept {
        const auto rule = cache_.lookup(key);
        if (rule.mode == DeliveryMode::Denied ||
            static_cast<std::uint8_t>(requested_mode) > static_cast<std::uint8_t>(rule.mode) ||
            static_cast<std::uint8_t>(requested_depth) > static_cast<std::uint8_t>(rule.max_depth)) {
            ++denied_subscriptions_;
            return SubscriptionDecision{};
        }
        ++authorized_subscriptions_;
        return SubscriptionDecision{
            .allowed = true,
            .mode = requested_mode,
            .max_depth = requested_depth,
        };
    }

    [[nodiscard]] std::uint64_t authorized_subscriptions() const noexcept {
        return authorized_subscriptions_;
    }
    [[nodiscard]] std::uint64_t denied_subscriptions() const noexcept {
        return denied_subscriptions_;
    }

    [[nodiscard]] const EntitlementsCache<TableSize>& cache() const noexcept { return cache_; }

private:
    const EntitlementsCache<TableSize>& cache_;
    std::uint64_t authorized_subscriptions_{0};
    std::uint64_t denied_subscriptions_{0};
};

}  // namespace md::dist
