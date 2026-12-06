#pragma once

#include "marketdata_pipeline.hpp"
#include "numa_topology.hpp"
#include "s3_object_sink.hpp"

#include <algorithm>
#include <array>
#include <charconv>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <string_view>

namespace md::config {

enum class ConfigError : std::uint8_t {
    None = 0,
    InvalidVenueId = 1,
    InvalidThreshold = 2,
    InvalidRateLimit = 3,
    InvalidPartitionCount = 4,
    PartitionCountMismatch = 5,
    EntitlementCapacityExceeded = 6,
    InvalidAffinity = 7,
    InvalidConflationInterval = 8,
    DangerousPartitionCount = 9,
    DangerousRateLimit = 10,
    InvalidS3Config = 11,
    AffinityBindingFailed = 12,
};

[[nodiscard]] constexpr std::string_view config_error_to_string(ConfigError err) noexcept {
    switch (err) {
        case ConfigError::None:
            return "ok";
        case ConfigError::InvalidVenueId:
            return "venue_id must be non-zero";
        case ConfigError::InvalidThreshold:
            return "hot_symbol_threshold must be non-zero";
        case ConfigError::InvalidRateLimit:
            return "archive_max_bytes_per_sec and archive_max_iops_per_sec must be non-zero";
        case ConfigError::InvalidPartitionCount:
            return "shared_partitions and fast_lane_partitions must be >= 1";
        case ConfigError::PartitionCountMismatch:
            return "configured partition counts do not match compiled platform topology";
        case ConfigError::EntitlementCapacityExceeded:
            return "initial_entitlements exceed platform EntitlementsCache capacity";
        case ConfigError::InvalidAffinity:
            return "numa_node must be [-1, 64] and base_core + total_partitions must be <= 1024 (or base_core == -1)";
        case ConfigError::InvalidConflationInterval:
            return "conflation_interval_ns must be in [1, 60_000_000_000]";
        case ConfigError::DangerousPartitionCount:
            return "shared_partitions and fast_lane_partitions must each be <= 64";
        case ConfigError::DangerousRateLimit:
            return "archive_max_bytes_per_sec must be >= sizeof(CanonicalEnvelope) and iops <= 10_000_000";
        case ConfigError::InvalidS3Config:
            return "s3_bucket and s3_prefix must be non-empty and s3_max_retries <= 16";
        case ConfigError::AffinityBindingFailed:
            return "failed to bind partition thread affinity";
    }
    return "unknown configuration error";
}

struct ConfigValidationResult {
    bool valid{false};
    ConfigError error{ConfigError::None};
    std::string_view message{""};
};

// Fixed-size, zero-allocation startup configuration for MarketDataPlatform.
// Runtime mutations after startup are restricted exclusively to ControlPlane.
template <std::size_t MaxInitialEntitlements = 64>
struct PlatformConfig {
    std::uint32_t venue_id{1};
    std::uint64_t hot_symbol_threshold{10'000};
    std::uint64_t conflation_interval_ns{100'000'000ULL};
    std::uint64_t archive_max_bytes_per_sec{10'000'000ULL};
    std::uint64_t archive_max_iops_per_sec{1000};
    std::int32_t numa_node{-1};
    std::int32_t base_core{-1};
    std::size_t shared_partitions{2};
    std::size_t fast_lane_partitions{1};
    md::archive::S3SinkConfig s3_config{};

    std::array<md::dist::EntitlementRule, MaxInitialEntitlements> initial_entitlements{};
    std::size_t initial_entitlement_count{0};

    bool add_entitlement(const md::dist::EntitlementRule& rule) noexcept {
        if (initial_entitlement_count >= MaxInitialEntitlements) return false;
        initial_entitlements[initial_entitlement_count++] = rule;
        return true;
    }

    [[nodiscard]] ConfigValidationResult validate() const noexcept {
        auto fail = [](ConfigError err) noexcept -> ConfigValidationResult {
            return {false, err, config_error_to_string(err)};
        };
        if (venue_id == 0) return fail(ConfigError::InvalidVenueId);
        if (hot_symbol_threshold == 0) return fail(ConfigError::InvalidThreshold);
        if (conflation_interval_ns == 0 || conflation_interval_ns > 60'000'000'000ULL) {
            return fail(ConfigError::InvalidConflationInterval);
        }
        if (archive_max_bytes_per_sec == 0 || archive_max_iops_per_sec == 0) {
            return fail(ConfigError::InvalidRateLimit);
        }
        if (archive_max_bytes_per_sec < sizeof(md::hotpath::CanonicalEnvelope) ||
            archive_max_iops_per_sec > 10'000'000ULL) {
            return fail(ConfigError::DangerousRateLimit);
        }
        if (shared_partitions == 0 || fast_lane_partitions == 0) {
            return fail(ConfigError::InvalidPartitionCount);
        }
        if (shared_partitions > 64 || fast_lane_partitions > 64) {
            return fail(ConfigError::DangerousPartitionCount);
        }
        if (numa_node < -1 || numa_node > 64 || base_core < -1) {
            return fail(ConfigError::InvalidAffinity);
        }
        if (base_core >= 0 &&
            (static_cast<std::size_t>(base_core) + shared_partitions + fast_lane_partitions > 1024)) {
            return fail(ConfigError::InvalidAffinity);
        }
        if (s3_config.bucket[0] == '\0' || s3_config.prefix[0] == '\0' ||
            s3_config.max_retries > 16) {
            return fail(ConfigError::InvalidS3Config);
        }
        return {true, ConfigError::None, config_error_to_string(ConfigError::None)};
    }
};

namespace detail {

[[nodiscard]] inline std::string_view trim(std::string_view sv) noexcept {
    while (!sv.empty() && (sv.front() == ' ' || sv.front() == '\t' || sv.front() == '\r')) {
        sv.remove_prefix(1);
    }
    while (!sv.empty() && (sv.back() == ' ' || sv.back() == '\t' || sv.back() == '\r')) {
        sv.remove_suffix(1);
    }
    return sv;
}

template <typename IntT>
bool parse_int(std::string_view sv, IntT& out) noexcept {
    sv = trim(sv);
    if (sv.empty()) return false;
    const auto* begin = sv.data();
    const auto* end = sv.data() + sv.size();
    const auto res = std::from_chars(begin, end, out);
    return res.ec == std::errc{} && res.ptr == end;
}

template <std::size_t N>
void copy_cstr(std::array<char, N>& dst, std::string_view src) noexcept {
    dst.fill('\0');
    const std::size_t n = std::min(src.size(), N - 1);
    if (n > 0) {
        std::memcpy(dst.data(), src.data(), n);
    }
}

[[nodiscard]] inline bool parse_entitlement_spec(std::string_view spec,
                                                 md::dist::EntitlementRule& out) noexcept {
    // Format: firm_id:user_id:venue_id:asset_class:mode:depth
    std::array<std::string_view, 6> parts{};
    std::size_t count = 0;
    while (!spec.empty() && count < 6) {
        const auto pos = spec.find(':');
        if (pos == std::string_view::npos) {
            parts[count++] = spec;
            break;
        }
        parts[count++] = spec.substr(0, pos);
        spec.remove_prefix(pos + 1);
    }
    if (count != 6) return false;

    std::uint32_t firm = 0, user = 0;
    std::uint16_t venue = 0;
    std::uint8_t ac = 0, mode = 0, depth = 0;
    if (!parse_int(parts[0], firm) || !parse_int(parts[1], user) ||
        !parse_int(parts[2], venue) || !parse_int(parts[3], ac) ||
        !parse_int(parts[4], mode) || !parse_int(parts[5], depth)) {
        return false;
    }

    out = md::dist::EntitlementRule{
        .key = md::dist::EntitlementKey{
            .firm_id = firm,
            .user_id = user,
            .venue_id = venue,
            .asset_class = static_cast<md::hotpath::AssetClass>(ac),
        },
        .mode = static_cast<md::dist::DeliveryMode>(mode),
        .max_depth = static_cast<md::dist::DepthLevel>(depth),
        .occupied = true,
    };
    return true;
}

}  // namespace detail

// Zero-allocation line-by-line key=value config parser (comments '#' and blank lines ignored).
template <std::size_t MaxInitialEntitlements>
[[nodiscard]] bool parse_config_kv(std::string_view text,
                                   PlatformConfig<MaxInitialEntitlements>& cfg) noexcept {
    while (!text.empty()) {
        const auto nl = text.find('\n');
        std::string_view line = (nl == std::string_view::npos) ? text : text.substr(0, nl);
        if (nl == std::string_view::npos) {
            text = {};
        } else {
            text.remove_prefix(nl + 1);
        }

        line = detail::trim(line);
        if (line.empty() || line.front() == '#') continue;

        const auto eq = line.find('=');
        if (eq == std::string_view::npos) return false;
        const auto key = detail::trim(line.substr(0, eq));
        const auto val = detail::trim(line.substr(eq + 1));

        if (key == "venue_id") {
            if (!detail::parse_int(val, cfg.venue_id)) return false;
        } else if (key == "hot_symbol_threshold") {
            if (!detail::parse_int(val, cfg.hot_symbol_threshold)) return false;
        } else if (key == "conflation_interval_ns") {
            if (!detail::parse_int(val, cfg.conflation_interval_ns)) return false;
        } else if (key == "archive_max_bytes_per_sec") {
            if (!detail::parse_int(val, cfg.archive_max_bytes_per_sec)) return false;
        } else if (key == "archive_max_iops_per_sec") {
            if (!detail::parse_int(val, cfg.archive_max_iops_per_sec)) return false;
        } else if (key == "numa_node") {
            if (!detail::parse_int(val, cfg.numa_node)) return false;
        } else if (key == "base_core") {
            if (!detail::parse_int(val, cfg.base_core)) return false;
        } else if (key == "shared_partitions") {
            if (!detail::parse_int(val, cfg.shared_partitions)) return false;
        } else if (key == "fast_lane_partitions") {
            if (!detail::parse_int(val, cfg.fast_lane_partitions)) return false;
        } else if (key == "s3_bucket") {
            detail::copy_cstr(cfg.s3_config.bucket, val);
        } else if (key == "s3_prefix") {
            detail::copy_cstr(cfg.s3_config.prefix, val);
        } else if (key == "s3_max_retries") {
            if (!detail::parse_int(val, cfg.s3_config.max_retries)) return false;
        } else if (key == "entitlement") {
            md::dist::EntitlementRule rule{};
            if (!detail::parse_entitlement_spec(val, rule) || !cfg.add_entitlement(rule)) {
                return false;
            }
        } else {
            return false;
        }
    }
    return true;
}

// Applies validated startup configuration (entitlements + NUMA/CPU pinning) to a MarketDataPlatform.
template <std::size_t NumShared,
          std::size_t RingCap,
          std::size_t MaxInstruments,
          std::size_t MaxSegmentEvents,
          std::size_t NumFastLane,
          std::size_t MaxInitialEntitlements>
[[nodiscard]] ConfigValidationResult deploy_startup_config(
    md::platform::MarketDataPlatform<NumShared, RingCap, MaxInstruments, MaxSegmentEvents, NumFastLane>&
        platform,
    const PlatformConfig<MaxInitialEntitlements>& cfg,
    md::platform::IThreadPinningPolicy& pinning_policy) noexcept {
    const auto v = cfg.validate();
    if (!v.valid) return v;
    if (cfg.shared_partitions != NumShared || cfg.fast_lane_partitions != NumFastLane) {
        return {false,
                ConfigError::PartitionCountMismatch,
                config_error_to_string(ConfigError::PartitionCountMismatch)};
    }

    for (std::size_t i = 0; i < cfg.initial_entitlement_count; ++i) {
        if (!platform.control().update_entitlement(
                platform.entitlements(), cfg.initial_entitlements[i])) {
            return {false,
                    ConfigError::EntitlementCapacityExceeded,
                    config_error_to_string(ConfigError::EntitlementCapacityExceeded)};
        }
    }

    for (std::size_t p = 0; p < platform.kTotalPartitions; ++p) {
        if (!platform.bind_partition_affinity(p, pinning_policy, cfg.numa_node, cfg.base_core)) {
            return {false,
                    ConfigError::AffinityBindingFailed,
                    config_error_to_string(ConfigError::AffinityBindingFailed)};
        }
    }
    return {true, ConfigError::None, config_error_to_string(ConfigError::None)};
}

}  // namespace md::config
