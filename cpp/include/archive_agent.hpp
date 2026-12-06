#pragma once

#include "marketdata_hotpath.hpp"

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>

namespace md::archive {

// Token-bucket rate limiter for strict bandwidth (bytes/sec) and IOPS (ops/sec) caps
// so background archival never contends with the hot path.
class TokenBucketLimiter {
public:
    TokenBucketLimiter(std::uint64_t rate_per_sec, std::uint64_t burst_capacity) noexcept
        : rate_per_sec_(rate_per_sec),
          burst_capacity_(burst_capacity),
          tokens_(static_cast<double>(burst_capacity)) {}

    void refill(std::uint64_t now_ns) noexcept {
        if (last_refill_ns_ == 0) {
            last_refill_ns_ = now_ns;
            return;
        }
        if (now_ns <= last_refill_ns_) return;
        const double elapsed_sec = static_cast<double>(now_ns - last_refill_ns_) / 1e9;
        tokens_ = std::min(static_cast<double>(burst_capacity_),
                           tokens_ + elapsed_sec * static_cast<double>(rate_per_sec_));
        last_refill_ns_ = now_ns;
    }

    [[nodiscard]] bool try_consume(std::uint64_t cost, std::uint64_t now_ns) noexcept {
        refill(now_ns);
        const auto dcost = static_cast<double>(cost);
        if (tokens_ < dcost) return false;
        tokens_ -= dcost;
        return true;
    }

private:
    std::uint64_t rate_per_sec_;
    std::uint64_t burst_capacity_;
    double tokens_;
    std::uint64_t last_refill_ns_{0};
};

struct ArchiveTelemetry {
    std::uint64_t events_consumed{0};
    std::uint64_t segments_flushed{0};
    std::uint64_t bytes_uploaded{0};
    std::uint64_t upload_failures{0};
    std::uint64_t rate_limit_deferrals{0};
};

// Pluggable S3-compatible object sink (implemented by S3/Parquet/Zstd uploader in cold path).
class IObjectSink {
public:
    virtual ~IObjectSink() = default;
    virtual bool put_segment(std::uint64_t segment_id,
                             const std::byte* data,
                             std::size_t size_bytes) noexcept = 0;
};

// Background Upload Agent:
// Drains from archive_ring, batches into immutable segments, and uploads under
// strict bandwidth and IOPS limits.
template <std::size_t RingCap, std::size_t MaxSegmentEvents>
class BackgroundUploadAgent {
public:
    BackgroundUploadAgent(md::hotpath::SpscRingBuffer<md::hotpath::CanonicalEnvelope, RingCap>& ring,
                          IObjectSink& sink,
                          std::uint64_t max_bytes_per_sec,
                          std::uint64_t max_iops_per_sec) noexcept
        : ring_(ring),
          sink_(sink),
          bw_limiter_(max_bytes_per_sec, max_bytes_per_sec),
          iops_limiter_(max_iops_per_sec, max_iops_per_sec) {}

    // Single poll iteration run on a dedicated low-priority background thread.
    void poll_once(std::uint64_t now_ns) noexcept {
        md::hotpath::CanonicalEnvelope env{};
        while (segment_count_ < MaxSegmentEvents && ring_.try_pop(env)) {
            segment_buf_[segment_count_++] = env;
            ++telemetry_.events_consumed;
        }

        if (segment_count_ == 0) return;

        // Flush when segment is full (or caller triggers flush).
        if (segment_count_ == MaxSegmentEvents) {
            try_flush(now_ns);
        }
    }

    bool try_flush(std::uint64_t now_ns) noexcept {
        if (segment_count_ == 0) return true;
        const std::size_t raw_bytes = segment_count_ * sizeof(md::hotpath::CanonicalEnvelope);

        if (!iops_limiter_.try_consume(1, now_ns) ||
            !bw_limiter_.try_consume(raw_bytes, now_ns)) {
            ++telemetry_.rate_limit_deferrals;
            return false;
        }

        const bool ok = sink_.put_segment(
            next_segment_id_,
            reinterpret_cast<const std::byte*>(segment_buf_.data()),
            raw_bytes);
        if (ok) {
            ++next_segment_id_;
            ++telemetry_.segments_flushed;
            telemetry_.bytes_uploaded += raw_bytes;
            segment_count_ = 0;
            return true;
        }
        ++telemetry_.upload_failures;
        return false;
    }

    [[nodiscard]] const ArchiveTelemetry& telemetry() const noexcept { return telemetry_; }
    [[nodiscard]] double ring_fill_ratio() const noexcept { return ring_.fill_ratio(); }
    [[nodiscard]] std::size_t buffered_events() const noexcept { return segment_count_; }

private:
    md::hotpath::SpscRingBuffer<md::hotpath::CanonicalEnvelope, RingCap>& ring_;
    IObjectSink& sink_;
    TokenBucketLimiter bw_limiter_;
    TokenBucketLimiter iops_limiter_;
    std::array<md::hotpath::CanonicalEnvelope, MaxSegmentEvents> segment_buf_{};
    std::size_t segment_count_{0};
    std::uint64_t next_segment_id_{1};
    ArchiveTelemetry telemetry_{};
};

}  // namespace md::archive
