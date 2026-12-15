#pragma once

#include "marketdata_pipeline.hpp"

#include <array>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <string_view>

namespace md::control {

[[nodiscard]] constexpr const char* lifecycle_state_name(PlatformLifecycleState state) noexcept {
    switch (state) {
        case PlatformLifecycleState::Initializing:
            return "initializing";
        case PlatformLifecycleState::Ready:
            return "ready";
        case PlatformLifecycleState::Draining:
            return "draining";
        case PlatformLifecycleState::Stopped:
            return "stopped";
    }
    return "unknown";
}

struct HealthHttpResponse {
    int http_status{503};
    std::size_t body_len{0};
    bool truncated{false};
};

// Formats a zero-allocation JSON payload and HTTP status (200 vs 503) for /healthz or /readyz.
template <std::size_t BufSize>
[[nodiscard]] inline HealthHttpResponse format_health_json(
    const HealthStatus& health,
    bool readiness_probe,
    std::array<char, BufSize>& out_buf) noexcept {
    const bool ok = readiness_probe ? health.ready : health.live;
    const int status = ok ? 200 : 503;
    const int n = std::snprintf(
        out_buf.data(),
        out_buf.size(),
        "{\"status\":\"%s\",\"lifecycle\":\"%s\",\"live\":%s,\"ready\":%s,\"degraded\":%s,"
        "\"fast_lane_overloads\":%llu,\"edge_backpressure_drops\":%llu,"
        "\"archive_upload_failures\":%llu,\"max_dist_ring_fill\":%.4f,"
        "\"max_archive_ring_fill\":%.4f}\n",
        ok ? "ok" : "unavailable",
        lifecycle_state_name(health.lifecycle),
        health.live ? "true" : "false",
        health.ready ? "true" : "false",
        health.degraded ? "true" : "false",
        static_cast<unsigned long long>(health.fast_lane_overloads),
        static_cast<unsigned long long>(health.edge_backpressure_drops),
        static_cast<unsigned long long>(health.archive_upload_failures),
        health.max_dist_ring_fill,
        health.max_archive_ring_fill);
    if (n < 0) {
        out_buf[0] = '\0';
        return {status, 0, true};
    }
    const auto un = static_cast<std::size_t>(n);
    if (un >= BufSize) {
        return {status, BufSize - 1, true};
    }
    return {status, un, false};
}

// Cold-path metrics export interface (Prometheus, OpenTelemetry, StatsD, etc.).
// Always invoked from a control-plane / monitoring thread, never from real-time threads.
class IMetricsSink {
public:
    virtual ~IMetricsSink() = default;
    virtual void write_gauge(const char* name, double value) noexcept = 0;
    virtual void write_counter(const char* name, std::uint64_t value) noexcept = 0;
    virtual void flush() noexcept = 0;
};

// Zero-allocation Prometheus text-exposition formatter for /metrics HTTP endpoints.
template <std::size_t BufSize = 8192>
class PrometheusTextExporter final : public IMetricsSink {
public:
    explicit PrometheusTextExporter(std::uint32_t venue_id = 0, bool emit_type_headers = false) noexcept
        : venue_id_(venue_id), emit_type_headers_(emit_type_headers) {}

    void reset() noexcept {
        offset_ = 0;
        truncated_ = false;
        buf_[0] = '\0';
    }

    void write_gauge(const char* name, double value) noexcept override {
        if (emit_type_headers_) {
            append_fmt("# TYPE md_platform_%s gauge\n", name);
        }
        if (venue_id_ != 0) {
            append_fmt("md_platform_%s{venue_id=\"%u\"} %.6f\n", name, venue_id_, value);
        } else {
            append_fmt("md_platform_%s %.6f\n", name, value);
        }
    }

    void write_counter(const char* name, std::uint64_t value) noexcept override {
        if (emit_type_headers_) {
            append_fmt("# TYPE md_platform_%s counter\n", name);
        }
        if (venue_id_ != 0) {
            append_fmt("md_platform_%s{venue_id=\"%u\"} %llu\n",
                       name,
                       venue_id_,
                       static_cast<unsigned long long>(value));
        } else {
            append_fmt("md_platform_%s %llu\n", name, static_cast<unsigned long long>(value));
        }
    }

    void flush() noexcept override {}

    [[nodiscard]] std::string_view view() const noexcept {
        return std::string_view(buf_.data(), offset_);
    }
    [[nodiscard]] std::size_t size() const noexcept { return offset_; }
    [[nodiscard]] bool truncated() const noexcept { return truncated_; }

private:
    template <typename... Args>
    void append_fmt(const char* fmt, Args... args) noexcept {
        if (offset_ >= BufSize - 1) {
            truncated_ = true;
            return;
        }
        const int n = std::snprintf(buf_.data() + offset_, BufSize - offset_, fmt, args...);
        if (n < 0) {
            truncated_ = true;
            return;
        }
        const auto un = static_cast<std::size_t>(n);
        if (offset_ + un >= BufSize) {
            offset_ = BufSize - 1;
            truncated_ = true;
        } else {
            offset_ += un;
        }
    }

    std::uint32_t venue_id_{0};
    bool emit_type_headers_{false};
    std::array<char, BufSize> buf_{};
    std::size_t offset_{0};
    bool truncated_{false};
};

// Off-hot-path Telemetry Exporter: snapshots ControlPlane telemetry, HealthStatus,
// and MultiHopLatencyTracker histograms into any IMetricsSink.
class TelemetryExporter {
public:
    template <typename PlatformT>
    static void export_snapshot(const PlatformT& platform, IMetricsSink& sink) noexcept {
        const auto snap = platform.telemetry();
        const auto health = platform.health_status();
        const auto& e2e = platform.latency_tracker().end_to_end();

        // Health & lifecycle gauges
        sink.write_gauge("health_live", health.live ? 1.0 : 0.0);
        sink.write_gauge("health_ready", health.ready ? 1.0 : 0.0);
        sink.write_gauge("health_degraded", health.degraded ? 1.0 : 0.0);
        sink.write_gauge("lifecycle_state", static_cast<double>(health.lifecycle));

        // Ring saturation gauges
        sink.write_gauge("max_dist_ring_fill_ratio", snap.max_dist_ring_fill);
        sink.write_gauge("max_archive_ring_fill_ratio", snap.max_archive_ring_fill);

        // Correctness & operational counters
        sink.write_counter("sequence_gaps_total", snap.sequence_gaps);
        sink.write_counter("lvc_insert_failures_total", platform.lvc_insert_failures());
        std::uint64_t archive_push_failures = 0;
        for (std::size_t p = 0; p < PlatformT::kTotalPartitions; ++p) {
            archive_push_failures += platform.partition_metrics(p).archive_push_failures;
        }
        sink.write_counter("archive_push_failures_total", archive_push_failures);
        sink.write_counter("recovery_update_rejects_total", platform.recovery_update_rejects());
        sink.write_counter("recovery_stale_table_overflows_total",
                           platform.recovery_stale_table_overflows());
        sink.write_counter("ab_divergences_total", snap.ab_divergences);
        sink.write_counter("hot_symbol_migrations_total", snap.hot_symbol_migrations);
        sink.write_counter("fast_lane_overloads_total", health.fast_lane_overloads);
        sink.write_counter("edge_backpressure_drops_total", health.edge_backpressure_drops);

        // Archival counters
        sink.write_counter("archive_events_consumed_total", snap.archive_stats.events_consumed);
        sink.write_counter("archive_segments_flushed_total", snap.archive_stats.segments_flushed);
        sink.write_counter("archive_bytes_uploaded_total", snap.archive_stats.bytes_uploaded);
        sink.write_counter("archive_upload_failures_total", snap.archive_stats.upload_failures);
        sink.write_counter("archive_push_failures_total", platform.archive_push_failures());
        sink.write_counter("archive_rate_limit_deferrals_total",
                           snap.archive_stats.rate_limit_deferrals);

        // E2E latency histogram buckets (cumulative)
        std::uint64_t cum = 0;
        static constexpr std::array<const char*, 7> kBucketNames = {
            "e2e_latency_bucket_le_1us",
            "e2e_latency_bucket_le_5us",
            "e2e_latency_bucket_le_10us",
            "e2e_latency_bucket_le_50us",
            "e2e_latency_bucket_le_100us",
            "e2e_latency_bucket_le_500us",
            "e2e_latency_bucket_inf",
        };
        for (std::size_t i = 0; i < 7; ++i) {
            cum += e2e.bucket(i);
            sink.write_counter(kBucketNames[i], cum);
        }
        sink.write_counter("e2e_latency_count", e2e.count());
        sink.write_gauge("e2e_latency_clock_realtime", 1.0);
        sink.write_counter("wire_to_fh_latency_count",
                           platform.latency_tracker().wire_to_fh().count());

        sink.flush();
    }
};

}  // namespace md::control
