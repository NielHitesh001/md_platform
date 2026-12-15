#pragma once

#include "marketdata_pipeline.hpp"
#include "numa_topology.hpp"
#include "platform_version.hpp"
#include "s3_object_sink.hpp"

#include <algorithm>
#include <array>
#include <charconv>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <string_view>

namespace md::config {

inline constexpr std::uint64_t kRuntimeArchiveMaxSegmentEvents = 64;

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
    DuplicateConfigKey = 13,
    UnknownConfigKey = 14,
    ContractVersionMismatch = 15,
    OverlappingCpuAffinity = 16,
    NonexistentCpuCore = 17,
    NumaNodeMismatch = 18,
    InvalidSyntax = 19,
    InvalidTimeout = 20,
    InvalidReplayEndpoint = 21,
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
            return "archive_max_bytes_per_sec must cover a full runtime segment and iops <= 10_000_000";
        case ConfigError::InvalidS3Config:
            return "invalid S3 bucket, prefix, endpoint, retries, or timeout configuration";
        case ConfigError::AffinityBindingFailed:
            return "failed to bind partition thread affinity";
        case ConfigError::DuplicateConfigKey:
            return "duplicate configuration key";
        case ConfigError::UnknownConfigKey:
            return "unknown configuration key";
        case ConfigError::ContractVersionMismatch:
            return "configured contract_version does not match binary contract version";
        case ConfigError::OverlappingCpuAffinity:
            return "overlapping CPU core pinning between latency-critical partitions without override";
        case ConfigError::NonexistentCpuCore:
            return "configured CPU core exceeds available host CPU cores";
        case ConfigError::NumaNodeMismatch:
            return "configured NUMA node does not match NIC NUMA node";
        case ConfigError::InvalidSyntax:
            return "invalid configuration syntax or value";
        case ConfigError::InvalidTimeout:
            return "force_exit_timeout_ms must be in [1, INT64_MAX]";
        case ConfigError::InvalidReplayEndpoint:
            return "replay_port requires feed_port, replay_server_ip, and replay_session of at most 10 bytes";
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
    static constexpr std::size_t kMaxPartitionOverrides = 128;

    PlatformConfig() noexcept {
        partition_cpu_overrides.fill(-1);
        partition_numa_overrides.fill(-2);
    }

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

    // Additive runtime & per-partition fields (Milestone A).
    std::array<char, 16> contract_version{'1', '.', '0', '\0'};
    std::array<std::int32_t, kMaxPartitionOverrides> partition_cpu_overrides{};
    std::array<std::int32_t, kMaxPartitionOverrides> partition_numa_overrides{};
    bool allow_overlapping_cores{false};
    std::uint16_t metrics_port{9100};
    std::array<char, 64> metrics_bind_addr{'1', '2', '7', '.', '0', '.', '0', '.', '1', '\0'};
    std::array<char, 64> feed_bind_ip{'1', '2', '7', '.', '0', '.', '0', '.', '1', '\0'};
    std::uint16_t feed_port{0};
    std::array<char, 64> feed_multicast_group{};
    std::array<char, 64> feed_allowed_source_ip{};
    int feed_rcvbuf_bytes{262144};
    std::array<char, 64> replay_server_ip{};
    std::uint16_t replay_port{0};
    std::array<char, 11> replay_session{'N', 'A', 'S', 'D', 'A', 'Q', 'T', 'E', 'S', 'T', '\0'};
    std::array<char, 16> log_level{'i', 'n', 'f', 'o', '\0'};
    std::uint64_t force_exit_timeout_ms{5000};

    [[nodiscard]] std::int32_t effective_partition_cpu(std::size_t pid) const noexcept {
        if (pid < kMaxPartitionOverrides && partition_cpu_overrides[pid] >= 0) {
            return partition_cpu_overrides[pid];
        }
        return (base_core >= 0) ? (base_core + static_cast<std::int32_t>(pid)) : -1;
    }

    [[nodiscard]] std::int32_t effective_partition_numa(std::size_t pid) const noexcept {
        if (pid < kMaxPartitionOverrides && partition_numa_overrides[pid] >= -1) {
            return partition_numa_overrides[pid];
        }
        return numa_node;
    }

    bool add_entitlement(const md::dist::EntitlementRule& rule) noexcept {
        if (initial_entitlement_count >= MaxInitialEntitlements) return false;
        initial_entitlements[initial_entitlement_count++] = rule;
        return true;
    }

    [[nodiscard]] ConfigValidationResult validate() const noexcept {
        auto fail = [](ConfigError err) noexcept -> ConfigValidationResult {
            return {false, err, config_error_to_string(err)};
        };
        if (std::string_view(contract_version.data()) != md::version::kContractVersion) {
            return fail(ConfigError::ContractVersionMismatch);
        }
        if (venue_id == 0) return fail(ConfigError::InvalidVenueId);
        if (hot_symbol_threshold == 0) return fail(ConfigError::InvalidThreshold);
        if (conflation_interval_ns == 0 || conflation_interval_ns > 60'000'000'000ULL) {
            return fail(ConfigError::InvalidConflationInterval);
        }
        if (archive_max_bytes_per_sec == 0 || archive_max_iops_per_sec == 0) {
            return fail(ConfigError::InvalidRateLimit);
        }
        if (archive_max_bytes_per_sec <
                kRuntimeArchiveMaxSegmentEvents * sizeof(md::hotpath::CanonicalEnvelope) ||
            archive_max_iops_per_sec > 10'000'000ULL) {
            return fail(ConfigError::DangerousRateLimit);
        }
        if (force_exit_timeout_ms == 0 ||
            force_exit_timeout_ms > static_cast<std::uint64_t>(INT64_MAX)) {
            return fail(ConfigError::InvalidTimeout);
        }
        if (replay_port > 0 &&
            (feed_port == 0 || replay_server_ip[0] == '\0' || replay_session[0] == '\0')) {
            return fail(ConfigError::InvalidReplayEndpoint);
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
        const std::size_t total_parts = shared_partitions + fast_lane_partitions;
        for (std::size_t p = 0; p < total_parts && p < kMaxPartitionOverrides; ++p) {
            const std::int32_t pn = partition_numa_overrides[p];
            if (pn < -2 || pn > 64) return fail(ConfigError::InvalidAffinity);
            const std::int32_t pc = partition_cpu_overrides[p];
            if (pc < -1 || pc >= 1024) return fail(ConfigError::InvalidAffinity);
        }
        const std::string_view s3_endpoint(s3_config.endpoint_url.data());
        const bool endpoint_valid = s3_endpoint.empty() || s3_endpoint.starts_with("http://") ||
                                    s3_endpoint.starts_with("https://");
        if (s3_config.bucket[0] == '\0' || s3_config.prefix[0] == '\0' ||
            s3_config.region[0] == '\0' || s3_config.max_retries > 16 ||
            s3_config.connect_timeout_ms == 0 || s3_config.connect_timeout_ms > 120'000 ||
            s3_config.request_timeout_ms == 0 || s3_config.request_timeout_ms > 600'000 ||
            !endpoint_valid) {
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

inline bool parse_bool(std::string_view sv, bool& out) noexcept {
    sv = trim(sv);
    if (sv == "true" || sv == "1" || sv == "yes") {
        out = true;
        return true;
    }
    if (sv == "false" || sv == "0" || sv == "no") {
        out = false;
        return true;
    }
    return false;
}

template <std::size_t N>
bool copy_cstr(std::array<char, N>& dst, std::string_view src) noexcept {
    dst.fill('\0');
    const std::size_t n = std::min(src.size(), N - 1);
    if (n > 0) {
        std::memcpy(dst.data(), src.data(), n);
    }
    return n == src.size();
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
    if (mode > static_cast<std::uint8_t>(md::dist::DeliveryMode::UnconflatedRealTime) ||
        depth > static_cast<std::uint8_t>(md::dist::DepthLevel::L3) ||
        (ac != static_cast<std::uint8_t>(md::hotpath::AssetClass::Equity) &&
         ac != static_cast<std::uint8_t>(md::hotpath::AssetClass::Option) &&
         ac != static_cast<std::uint8_t>(md::hotpath::AssetClass::FixedIncome))) {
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

// Detailed key=value config parser: rejects unknown keys, duplicate keys (except `entitlement`),
// and supports dotted per-partition keys (`partition.<idx>.cpu`, `partition.<idx>.numa_node`).
template <std::size_t MaxInitialEntitlements, std::size_t ErrBufSize = 256>
[[nodiscard]] ConfigValidationResult parse_config_kv_detailed(
    std::string_view text,
    PlatformConfig<MaxInitialEntitlements>& cfg,
    std::array<char, ErrBufSize>& err_detail) noexcept {
    err_detail.fill('\0');
    constexpr std::size_t kMaxSeenKeys = 256;
    std::array<std::string_view, kMaxSeenKeys> seen_keys{};
    std::size_t seen_count = 0;

    auto fail_line = [&](ConfigError err, std::size_t line_no, std::string_view key) noexcept
        -> ConfigValidationResult {
        std::snprintf(err_detail.data(),
                      err_detail.size(),
                      "line %zu (key='%.*s'): %s",
                      line_no,
                      static_cast<int>(std::min<std::size_t>(key.size(), 64)),
                      key.data(),
                      config_error_to_string(err).data());
        return {false, err, config_error_to_string(err)};
    };

    std::size_t line_no = 0;
    while (!text.empty()) {
        ++line_no;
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
        if (eq == std::string_view::npos) {
            return fail_line(ConfigError::InvalidSyntax, line_no, line);
        }
        const auto key = detail::trim(line.substr(0, eq));
        const auto val = detail::trim(line.substr(eq + 1));
        if (key.empty()) {
            return fail_line(ConfigError::InvalidSyntax, line_no, key);
        }

        if (key != "entitlement") {
            for (std::size_t i = 0; i < seen_count; ++i) {
                if (seen_keys[i] == key) {
                    return fail_line(ConfigError::DuplicateConfigKey, line_no, key);
                }
            }
            if (seen_count < kMaxSeenKeys) {
                seen_keys[seen_count++] = key;
            }
        }

        if (key == "venue_id") {
            if (!detail::parse_int(val, cfg.venue_id)) return fail_line(ConfigError::InvalidSyntax, line_no, key);
        } else if (key == "hot_symbol_threshold") {
            if (!detail::parse_int(val, cfg.hot_symbol_threshold)) return fail_line(ConfigError::InvalidSyntax, line_no, key);
        } else if (key == "conflation_interval_ns") {
            if (!detail::parse_int(val, cfg.conflation_interval_ns)) return fail_line(ConfigError::InvalidSyntax, line_no, key);
        } else if (key == "archive_max_bytes_per_sec") {
            if (!detail::parse_int(val, cfg.archive_max_bytes_per_sec)) return fail_line(ConfigError::InvalidSyntax, line_no, key);
        } else if (key == "archive_max_iops_per_sec") {
            if (!detail::parse_int(val, cfg.archive_max_iops_per_sec)) return fail_line(ConfigError::InvalidSyntax, line_no, key);
        } else if (key == "numa_node") {
            if (!detail::parse_int(val, cfg.numa_node)) return fail_line(ConfigError::InvalidSyntax, line_no, key);
        } else if (key == "base_core") {
            if (!detail::parse_int(val, cfg.base_core)) return fail_line(ConfigError::InvalidSyntax, line_no, key);
        } else if (key == "shared_partitions") {
            if (!detail::parse_int(val, cfg.shared_partitions)) return fail_line(ConfigError::InvalidSyntax, line_no, key);
        } else if (key == "fast_lane_partitions") {
            if (!detail::parse_int(val, cfg.fast_lane_partitions)) return fail_line(ConfigError::InvalidSyntax, line_no, key);
        } else if (key == "s3_bucket") {
            if (!detail::copy_cstr(cfg.s3_config.bucket, val)) return fail_line(ConfigError::InvalidSyntax, line_no, key);
        } else if (key == "s3_prefix") {
            if (!detail::copy_cstr(cfg.s3_config.prefix, val)) return fail_line(ConfigError::InvalidSyntax, line_no, key);
        } else if (key == "s3_region") {
            if (!detail::copy_cstr(cfg.s3_config.region, val)) return fail_line(ConfigError::InvalidSyntax, line_no, key);
        } else if (key == "s3_max_retries") {
            if (!detail::parse_int(val, cfg.s3_config.max_retries)) return fail_line(ConfigError::InvalidSyntax, line_no, key);
        } else if (key == "s3_enabled") {
            if (!detail::parse_bool(val, cfg.s3_config.enabled)) return fail_line(ConfigError::InvalidSyntax, line_no, key);
        } else if (key == "s3_endpoint_url") {
            if (!detail::copy_cstr(cfg.s3_config.endpoint_url, val)) return fail_line(ConfigError::InvalidSyntax, line_no, key);
        } else if (key == "s3_connect_timeout_ms") {
            if (!detail::parse_int(val, cfg.s3_config.connect_timeout_ms)) return fail_line(ConfigError::InvalidSyntax, line_no, key);
        } else if (key == "s3_request_timeout_ms") {
            if (!detail::parse_int(val, cfg.s3_config.request_timeout_ms)) return fail_line(ConfigError::InvalidSyntax, line_no, key);
        } else if (key == "contract_version") {
            if (!detail::copy_cstr(cfg.contract_version, val)) return fail_line(ConfigError::InvalidSyntax, line_no, key);
        } else if (key == "allow_overlapping_cores") {
            if (!detail::parse_bool(val, cfg.allow_overlapping_cores)) return fail_line(ConfigError::InvalidSyntax, line_no, key);
        } else if (key == "metrics_port") {
            if (!detail::parse_int(val, cfg.metrics_port)) return fail_line(ConfigError::InvalidSyntax, line_no, key);
        } else if (key == "metrics_bind_addr") {
            if (!detail::copy_cstr(cfg.metrics_bind_addr, val)) return fail_line(ConfigError::InvalidSyntax, line_no, key);
        } else if (key == "feed_bind_ip") {
            if (!detail::copy_cstr(cfg.feed_bind_ip, val)) return fail_line(ConfigError::InvalidSyntax, line_no, key);
        } else if (key == "feed_port") {
            if (!detail::parse_int(val, cfg.feed_port)) return fail_line(ConfigError::InvalidSyntax, line_no, key);
        } else if (key == "feed_multicast_group") {
            if (!detail::copy_cstr(cfg.feed_multicast_group, val)) return fail_line(ConfigError::InvalidSyntax, line_no, key);
        } else if (key == "feed_allowed_source_ip") {
            if (!detail::copy_cstr(cfg.feed_allowed_source_ip, val)) return fail_line(ConfigError::InvalidSyntax, line_no, key);
        } else if (key == "feed_rcvbuf_bytes") {
            if (!detail::parse_int(val, cfg.feed_rcvbuf_bytes)) return fail_line(ConfigError::InvalidSyntax, line_no, key);
        } else if (key == "replay_server_ip") {
            if (!detail::copy_cstr(cfg.replay_server_ip, val)) return fail_line(ConfigError::InvalidSyntax, line_no, key);
        } else if (key == "replay_port") {
            if (!detail::parse_int(val, cfg.replay_port)) return fail_line(ConfigError::InvalidSyntax, line_no, key);
        } else if (key == "replay_session") {
            if (!detail::copy_cstr(cfg.replay_session, val)) return fail_line(ConfigError::InvalidSyntax, line_no, key);
        } else if (key == "log_level") {
            if (!detail::copy_cstr(cfg.log_level, val)) return fail_line(ConfigError::InvalidSyntax, line_no, key);
        } else if (key == "force_exit_timeout_ms") {
            if (!detail::parse_int(val, cfg.force_exit_timeout_ms)) return fail_line(ConfigError::InvalidSyntax, line_no, key);
        } else if (key.starts_with("partition.")) {
            std::string_view rest = key.substr(10);
            const auto dot = rest.find('.');
            if (dot == std::string_view::npos) {
                return fail_line(ConfigError::UnknownConfigKey, line_no, key);
            }
            std::size_t pid = 0;
            if (!detail::parse_int(rest.substr(0, dot), pid) ||
                pid >= PlatformConfig<MaxInitialEntitlements>::kMaxPartitionOverrides) {
                return fail_line(ConfigError::InvalidAffinity, line_no, key);
            }
            const auto field = rest.substr(dot + 1);
            if (field == "cpu") {
                if (!detail::parse_int(val, cfg.partition_cpu_overrides[pid])) {
                    return fail_line(ConfigError::InvalidSyntax, line_no, key);
                }
            } else if (field == "numa_node") {
                if (!detail::parse_int(val, cfg.partition_numa_overrides[pid])) {
                    return fail_line(ConfigError::InvalidSyntax, line_no, key);
                }
            } else {
                return fail_line(ConfigError::UnknownConfigKey, line_no, key);
            }
        } else if (key == "entitlement") {
            md::dist::EntitlementRule rule{};
            if (!detail::parse_entitlement_spec(val, rule) || !cfg.add_entitlement(rule)) {
                return fail_line(ConfigError::InvalidSyntax, line_no, key);
            }
        } else {
            return fail_line(ConfigError::UnknownConfigKey, line_no, key);
        }
    }
    return {true, ConfigError::None, config_error_to_string(ConfigError::None)};
}

// Backwards-compatible wrapper for parse_config_kv().
template <std::size_t MaxInitialEntitlements>
[[nodiscard]] bool parse_config_kv(std::string_view text,
                                   PlatformConfig<MaxInitialEntitlements>& cfg) noexcept {
    std::array<char, 256> err_buf{};
    return parse_config_kv_detailed(text, cfg, err_buf).valid;
}

// Validates runtime host safety: contract version, CPU core bounds, overlapping core pinning,
// and NIC/partition NUMA node consistency.
template <std::size_t MaxInitialEntitlements, std::size_t ErrBufSize = 256>
[[nodiscard]] ConfigValidationResult validate_runtime_safety(
    const PlatformConfig<MaxInitialEntitlements>& cfg,
    std::uint32_t available_cores,
    std::int32_t nic_numa_node,
    std::array<char, ErrBufSize>& err_detail) noexcept {
    err_detail.fill('\0');
    const auto base_v = cfg.validate();
    if (!base_v.valid) {
        std::snprintf(err_detail.data(), err_detail.size(), "%s", base_v.message.data());
        return base_v;
    }

    const std::size_t total_parts = cfg.shared_partitions + cfg.fast_lane_partitions;
    std::array<std::int32_t, 128> used_cores{};
    std::size_t used_count = 0;

    for (std::size_t p = 0; p < total_parts && p < 128; ++p) {
        const std::int32_t core = cfg.effective_partition_cpu(p);
        if (core >= 0) {
            if (available_cores > 0 && static_cast<std::uint32_t>(core) >= available_cores) {
                std::snprintf(err_detail.data(),
                              err_detail.size(),
                              "partition %zu requests cpu_core=%d, but host has %u cores",
                              p,
                              core,
                              available_cores);
                return {false,
                        ConfigError::NonexistentCpuCore,
                        config_error_to_string(ConfigError::NonexistentCpuCore)};
            }
            if (!cfg.allow_overlapping_cores) {
                for (std::size_t i = 0; i < used_count; ++i) {
                    if (used_cores[i] == core) {
                        std::snprintf(err_detail.data(),
                                      err_detail.size(),
                                      "partition %zu overlaps on cpu_core=%d (use allow_overlapping_cores = true to override)",
                                      p,
                                      core);
                        return {false,
                                ConfigError::OverlappingCpuAffinity,
                                config_error_to_string(ConfigError::OverlappingCpuAffinity)};
                    }
                }
            }
            used_cores[used_count++] = core;
        }

        const std::int32_t pnuma = cfg.effective_partition_numa(p);
        if (nic_numa_node >= 0 && pnuma >= 0 && pnuma != nic_numa_node) {
            std::snprintf(err_detail.data(),
                          err_detail.size(),
                          "partition %zu numa_node=%d mismatches NIC numa_node=%d",
                          p,
                          pnuma,
                          nic_numa_node);
            return {false,
                    ConfigError::NumaNodeMismatch,
                    config_error_to_string(ConfigError::NumaNodeMismatch)};
        }
    }
    return {true, ConfigError::None, config_error_to_string(ConfigError::None)};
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
        const std::int32_t pnuma = cfg.effective_partition_numa(p);
        const std::int32_t pcpu = cfg.effective_partition_cpu(p);
        const std::int32_t base_for_p =
            (pcpu >= 0) ? (pcpu - static_cast<std::int32_t>(p)) : -1;
        if (!platform.bind_partition_affinity(p, pinning_policy, pnuma, base_for_p)) {
            return {false,
                    ConfigError::AffinityBindingFailed,
                    config_error_to_string(ConfigError::AffinityBindingFailed)};
        }
    }
    return {true, ConfigError::None, config_error_to_string(ConfigError::None)};
}

}  // namespace md::config
