#include "marketdata_pipeline.hpp"
#include "s3_object_sink.hpp"

#include <cassert>
#include <cstring>
#include <iostream>
#include <string>
#include <vector>

using namespace md::archive;
using namespace md::hotpath;
using namespace md::recovery;
using namespace md::platform;

namespace {

class RecordingBackoff final : public IBackoffPolicy {
public:
    void wait_ns(std::uint64_t duration_ns) noexcept override {
        waits_ns.push_back(duration_ns);
    }
    std::vector<std::uint64_t> waits_ns;
};

class FaultInjectingS3Transport final : public IS3Transport {
public:
    std::vector<PutObjectStatus> scripted_responses;
    std::size_t idx{0};
    std::string last_bucket;
    std::string last_key;
    std::vector<std::string> keys;
    std::size_t total_bytes{0};

    PutObjectStatus put_object(const char* bucket,
                               const char* key,
                               const std::byte*,
                               std::size_t size_bytes) noexcept override {
        last_bucket = bucket;
        last_key = key;
        keys.emplace_back(key);
        if (idx < scripted_responses.size()) {
            const auto resp = scripted_responses[idx++];
            if (resp == PutObjectStatus::Ok) {
                total_bytes += size_bytes;
            }
            return resp;
        }
        total_bytes += size_bytes;
        return PutObjectStatus::Ok;
    }
};

class MockReplay final : public IReplayClient {
public:
    bool request_replay(const ReplayRequest&) noexcept override { return true; }
};

void test_transient_retry_and_backoff() {
    FaultInjectingS3Transport transport;
    transport.scripted_responses = {
        PutObjectStatus::TransientError,
        PutObjectStatus::Throttled,
        PutObjectStatus::Ok,
    };
    RecordingBackoff backoff;
    S3ObjectSink sink(transport, backoff, S3SinkConfig{
        .bucket = {"md-archive"},
        .prefix = {"segments/v1"},
        .max_retries = 3,
        .initial_backoff_ns = 50'000'000ULL,
        .max_backoff_ns = 200'000'000ULL,
    });

    std::array<std::byte, 128> payload{};
    assert(sink.put_segment(1, payload.data(), payload.size()));
    assert(transport.last_bucket == "md-archive");
    assert(transport.last_key.find("segments/v1/") == 0);
    assert(transport.last_key.ends_with("/segment_000000000001.mdseg"));
    assert(transport.keys[0] == transport.keys[1] && transport.keys[1] == transport.keys[2]);
    assert(backoff.waits_ns.size() == 2);
    assert(backoff.waits_ns[0] == 50'000'000ULL);
    assert(backoff.waits_ns[1] == 100'000'000ULL);
    assert(sink.metrics().put_attempts == 3);
    assert(sink.metrics().retries == 2);
    assert(sink.metrics().transient_failures == 2);
    assert(sink.metrics().put_successes == 1);
}

void test_segment_keys_do_not_collide_on_reused_local_ids() {
    FaultInjectingS3Transport transport;
    RecordingBackoff backoff;
    S3ObjectSink sink(transport, backoff, S3SinkConfig{.bucket = {"md-archive"}, .prefix = {"segments/v1"}});
    std::array<std::byte, 128> payload{};
    assert(sink.put_segment(1, payload.data(), payload.size()));
    assert(sink.put_segment(1, payload.data(), payload.size()));
    assert(transport.keys.size() == 2);
    assert(transport.keys[0] != transport.keys[1]);
}

void test_permanent_error_no_retry() {
    FaultInjectingS3Transport transport;
    transport.scripted_responses = {PutObjectStatus::PermanentError};
    RecordingBackoff backoff;
    S3ObjectSink sink(transport, backoff, S3SinkConfig{.bucket = {"md-archive"}, .prefix = {"segments/v1"}});

    std::array<std::byte, 128> payload{};
    assert(!sink.put_segment(7, payload.data(), payload.size()));
    assert(backoff.waits_ns.empty());
    assert(sink.metrics().put_attempts == 1);
    assert(sink.metrics().permanent_failures == 1);
    assert(sink.metrics().retries == 0);
}

void test_pipeline_integration_with_retry_exhaustion() {
    FaultInjectingS3Transport transport;
    // Exhaust all retries (1 initial + 2 retries = 3 failures), then succeed on next flush.
    transport.scripted_responses = {
        PutObjectStatus::TransientError,
        PutObjectStatus::TransientError,
        PutObjectStatus::TransientError,
        PutObjectStatus::Ok,
    };
    RecordingBackoff backoff;
    S3ObjectSink sink(transport, backoff, S3SinkConfig{
        .bucket = {"md-archive"},
        .prefix = {"segments/v1"},
        .max_retries = 2,
        .initial_backoff_ns = 10'000'000ULL,
        .max_backoff_ns = 100'000'000ULL,
    });
    MockReplay replay;

    MarketDataPlatform<2, 32, 64, 2, 1> platform(sink, replay);
    CanonicalEnvelope env{};
    env.header.msg_type = MsgType::EquityL3;
    env.header.instrument_id = 10;
    env.header.venue_seq = 1;
    env.header.ingest_ts_ns = 1000;
    platform.on_feed_packet(env, kFlagLineA, 1100);

    platform.poll_archival(1'000'000'000ULL);
    // First flush fails after exhausting retries; BackgroundUploadAgent retains buffered event.
    assert(!platform.try_flush_all_archival(2'000'000'000ULL));
    assert(platform.telemetry().archive_stats.upload_failures == 1);

    // Next flush succeeds without losing the buffered event.
    assert(platform.try_flush_all_archival(3'000'000'000ULL));
    assert(platform.telemetry().archive_stats.segments_flushed == 1);
    assert(sink.metrics().put_successes == 1);
}

}  // namespace

int main() {
    test_transient_retry_and_backoff();
    test_segment_keys_do_not_collide_on_reused_local_ids();
    test_permanent_error_no_retry();
    test_pipeline_integration_with_retry_exhaustion();
    std::cout << "All C++20 S3 object sink checks passed!\n";
    return 0;
}
