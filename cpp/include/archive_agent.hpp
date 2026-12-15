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
          bw_limiter_(max_bytes_per_sec,
                      std::max<std::uint64_t>(max_bytes_per_sec,
                                              MaxSegmentEvents * sizeof(md::hotpath::CanonicalEnvelope))),
          iops_limiter_(max_iops_per_sec, max_iops_per_sec) {}

    // Single poll iteration run on a dedicated low-priority background thread.
    void poll_once(std::uint64_t now_ns) noexcept {
        md::hotpath::CanonicalEnvelope env{};
        while (segment_count_ < MaxSegmentEvents && ring_.try_pop(env)) {
            if (segment_count_ == 0) segment_started_ns_ = now_ns;
            segment_buf_[segment_count_++] = env;
            events_consumed_.fetch_add(1, std::memory_order_relaxed);
        }

        if (segment_count_ == 0) return;

        // Flush when segment is full (or caller triggers flush).
        if (segment_count_ == MaxSegmentEvents ||
            (now_ns >= segment_started_ns_ && now_ns - segment_started_ns_ >= kMaxBufferAgeNs)) {
            try_flush(now_ns);
        }
    }

    bool try_flush(std::uint64_t now_ns) noexcept {
        if (segment_count_ == 0) return true;
        const std::size_t raw_bytes = segment_count_ * sizeof(md::hotpath::CanonicalEnvelope);

        if (!iops_limiter_.try_consume(1, now_ns) ||
            !bw_limiter_.try_consume(raw_bytes, now_ns)) {
            rate_limit_deferrals_.fetch_add(1, std::memory_order_relaxed);
            return false;
        }

        const bool ok = sink_.put_segment(
            next_segment_id_,
            reinterpret_cast<const std::byte*>(segment_buf_.data()),
            raw_bytes);
        if (ok) {
            ++next_segment_id_;
            segments_flushed_.fetch_add(1, std::memory_order_relaxed);
            bytes_uploaded_.fetch_add(raw_bytes, std::memory_order_relaxed);
            segment_count_ = 0;
            segment_started_ns_ = 0;
            return true;
        }
        upload_failures_.fetch_add(1, std::memory_order_relaxed);
        return false;
    }

    [[nodiscard]] ArchiveTelemetry telemetry() const noexcept {
        return ArchiveTelemetry{
            .events_consumed = events_consumed_.load(std::memory_order_relaxed),
            .segments_flushed = segments_flushed_.load(std::memory_order_relaxed),
            .bytes_uploaded = bytes_uploaded_.load(std::memory_order_relaxed),
            .upload_failures = upload_failures_.load(std::memory_order_relaxed),
            .rate_limit_deferrals = rate_limit_deferrals_.load(std::memory_order_relaxed),
        };
    }
    [[nodiscard]] double ring_fill_ratio() const noexcept { return ring_.fill_ratio(); }
    [[nodiscard]] std::size_t buffered_events() const noexcept { return segment_count_; }

private:
    static constexpr std::uint64_t kMaxBufferAgeNs = 1'000'000'000ULL;
    md::hotpath::SpscRingBuffer<md::hotpath::CanonicalEnvelope, RingCap>& ring_;
    IObjectSink& sink_;
    TokenBucketLimiter bw_limiter_;
    TokenBucketLimiter iops_limiter_;
    std::array<md::hotpath::CanonicalEnvelope, MaxSegmentEvents> segment_buf_{};
    std::size_t segment_count_{0};
    std::uint64_t next_segment_id_{1};
    std::uint64_t segment_started_ns_{0};
    std::atomic<std::uint64_t> events_consumed_{0};
    std::atomic<std::uint64_t> segments_flushed_{0};
    std::atomic<std::uint64_t> bytes_uploaded_{0};
    std::atomic<std::uint64_t> upload_failures_{0};
    std::atomic<std::uint64_t> rate_limit_deferrals_{0};
};

}  // namespace md::archive
