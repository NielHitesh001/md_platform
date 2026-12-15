#pragma once

#include "archive_agent.hpp"

#include <algorithm>
#include <array>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <chrono>
#include <cstring>
#include <limits>
#include <unistd.h>
#include <vector>

namespace md::archive {

enum class PutObjectStatus : std::uint8_t {
    Ok = 0,
    TransientError = 1,
    Throttled = 2,
    PermanentError = 3,
};

struct S3SinkConfig {
    std::array<char, 64> bucket{};
    std::array<char, 64> prefix{"segments/v1"};
    std::array<char, 32> region{"us-east-1"};
    std::array<char, 32> run_id{};
    std::array<char, 256> endpoint_url{};
    bool enabled{false};
    std::uint32_t max_retries{3};
    std::uint32_t connect_timeout_ms{5'000};
    std::uint32_t request_timeout_ms{30'000};
    std::uint64_t initial_backoff_ns{50'000'000ULL};
    std::uint64_t max_backoff_ns{2'000'000'000ULL};
};

struct S3SinkMetrics {
    std::uint64_t put_attempts{0};
    std::uint64_t put_successes{0};
    std::uint64_t retries{0};
    std::uint64_t transient_failures{0};
    std::uint64_t permanent_failures{0};
    std::uint64_t bytes_uploaded{0};
    std::uint64_t total_backoff_ns{0};
};

// Cold-path transport interface implemented by a real S3 / HTTP client (e.g. AWS SDK / libcurl).
class IS3Transport {
public:
    virtual ~IS3Transport() = default;

    [[nodiscard]] virtual PutObjectStatus put_object(
        const char* bucket,
        const char* key,
        const std::byte* data,
        std::size_t size_bytes) noexcept = 0;
};

// Pluggable backoff hook (allows deterministic zero-sleep unit tests and real thread sleep in prod).
class IBackoffPolicy {
public:
    virtual ~IBackoffPolicy() = default;
    virtual void wait_ns(std::uint64_t duration_ns) noexcept = 0;
};

// Production-oriented S3-compatible IObjectSink for BackgroundUploadAgent.
// Runs strictly on the cold background archival thread; never touches the hot path.
class S3ObjectSink final : public IObjectSink {
public:
    S3ObjectSink(IS3Transport& transport,
                 IBackoffPolicy& backoff,
                 S3SinkConfig config = {}) noexcept
        : transport_(transport), backoff_(backoff), config_(config) {
        if (config_.run_id[0] == '\0') {
            const auto epoch_ns = static_cast<std::uint64_t>(
                std::chrono::duration_cast<std::chrono::nanoseconds>(
                    std::chrono::system_clock::now().time_since_epoch())
                    .count());
            std::snprintf(config_.run_id.data(), config_.run_id.size(), "%llx-%x",
                          static_cast<unsigned long long>(epoch_ns),
                          static_cast<unsigned int>(::getpid()));
        }
    }

    bool put_segment(std::uint64_t segment_id,
                     const std::byte* data,
                     std::size_t size_bytes) noexcept override {
        constexpr std::array<std::byte, 8> magic{
            std::byte{'M'}, std::byte{'D'}, std::byte{'S'}, std::byte{'E'},
            std::byte{'G'}, std::byte{'1'}, std::byte{'\r'}, std::byte{'\n'}};
        constexpr std::size_t header_size = 16;
        if (data == nullptr || size_bytes == 0 ||
            size_bytes % 128U != 0 ||
            size_bytes / 128U > UINT32_MAX ||
            size_bytes > std::numeric_limits<std::size_t>::max() - header_size) {
            ++metrics_.permanent_failures;
            return false;
        }
        std::vector<std::byte> object;
        try {
            object.resize(header_size + size_bytes);
        } catch (...) {
            ++metrics_.permanent_failures;
            return false;
        }
        std::memcpy(object.data(), magic.data(), magic.size());
        object[8] = std::byte{1};  // segment format version
        object[9] = std::byte{std::endian::native == std::endian::little ? 1 : 2};
        object[10] = std::byte{128};
        object[11] = std::byte{0};
        const auto count = static_cast<std::uint32_t>(size_bytes / 128U);
        for (unsigned i = 0; i < 4; ++i) {
            object[12U + i] = static_cast<std::byte>((count >> (i * 8U)) & 0xffU);
        }
        std::memcpy(object.data() + header_size, data, size_bytes);
        std::array<char, 192> key_buf{};
        const auto object_id = next_object_id_.fetch_add(1, std::memory_order_relaxed);
        (void)segment_id;
        std::snprintf(key_buf.data(),
                      key_buf.size(),
                      "%s/%s/segment_%012llu.mdseg",
                      config_.prefix.data(),
                      config_.run_id.data(),
                      static_cast<unsigned long long>(object_id));

        std::uint64_t delay_ns = config_.initial_backoff_ns;
        for (std::uint32_t attempt = 0; attempt <= config_.max_retries; ++attempt) {
            if (attempt > 0) {
                ++metrics_.retries;
                metrics_.total_backoff_ns += delay_ns;
                backoff_.wait_ns(delay_ns);
                delay_ns = std::min(delay_ns * 2, config_.max_backoff_ns);
            }

            ++metrics_.put_attempts;
            const auto status = transport_.put_object(
                config_.bucket.data(), key_buf.data(), object.data(), object.size());

            if (status == PutObjectStatus::Ok) {
                ++metrics_.put_successes;
                metrics_.bytes_uploaded += object.size();
                return true;
            }
            if (status == PutObjectStatus::PermanentError) {
                ++metrics_.permanent_failures;
                return false;
            }
            ++metrics_.transient_failures;
        }
        return false;
    }

    [[nodiscard]] const S3SinkMetrics& metrics() const noexcept { return metrics_; }
    [[nodiscard]] const S3SinkConfig& config() const noexcept { return config_; }

private:
    IS3Transport& transport_;
    IBackoffPolicy& backoff_;
    S3SinkConfig config_;
    S3SinkMetrics metrics_{};
    std::atomic<std::uint64_t> next_object_id_{1};
};

}  // namespace md::archive
