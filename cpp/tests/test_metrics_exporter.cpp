#include "metrics_exporter.hpp"

#include <cassert>
#include <iostream>
#include <string_view>

using namespace md::control;
using namespace md::hotpath;
using namespace md::archive;
using namespace md::recovery;
using namespace md::platform;

namespace {

class MockSink final : public IObjectSink {
public:
    bool put_segment(std::uint64_t, const std::byte*, std::size_t) noexcept override {
        return true;
    }
};

class MockReplay final : public IReplayClient {
public:
    bool request_replay(const ReplayRequest&) noexcept override { return true; }
};

void test_prometheus_export() {
    MockSink sink;
    MockReplay replay;
    MarketDataPlatform<2, 64, 64, 2, 1> platform(sink, replay, /*venue_id=*/1, /*hot_threshold=*/10);

    // Ingest seq 1, then gap to seq 3
    CanonicalEnvelope env{};
    env.header.msg_type = MsgType::EquityL3;
    env.header.instrument_id = 42;
    env.header.venue_seq = 1;
    env.header.ingest_ts_ns = 1'000'000;
    platform.on_feed_packet(env, kFlagLineA, 1'000'500);

    env.header.venue_seq = 3;
    env.header.ingest_ts_ns = 1'001'000;
    platform.on_feed_packet(env, kFlagLineA, 1'001'500);
    platform.poll_pending_reorder(2'001'500);

    for (std::size_t p = 0; p < platform.kTotalPartitions; ++p) {
        (void)platform.poll_distribution(p, 1'002'000, [](const CanonicalEnvelope&) noexcept {});
    }
    platform.poll_archival(1'000'000'000ULL);
    (void)platform.try_flush_all_archival(2'000'000'000ULL);

    PrometheusTextExporter<8192> exporter;
    TelemetryExporter::export_snapshot(platform, exporter);
    assert(!exporter.truncated());

    const std::string_view text = exporter.view();
    assert(text.find("md_platform_health_live 1.000000") != std::string_view::npos);
    assert(text.find("md_platform_health_ready 1.000000") != std::string_view::npos);
    assert(text.find("md_platform_sequence_gaps_total 1") != std::string_view::npos);
    assert(text.find("md_platform_archive_segments_flushed_total 1") != std::string_view::npos);
    assert(text.find("md_platform_archive_push_failures_total 0") != std::string_view::npos);
    assert(text.find("md_platform_e2e_latency_count 3") != std::string_view::npos);
    assert(text.find("md_platform_e2e_latency_bucket_inf 3") != std::string_view::npos);

    // Verify truncation safety on tiny buffer
    PrometheusTextExporter<64> tiny;
    TelemetryExporter::export_snapshot(platform, tiny);
    assert(tiny.truncated());
    assert(tiny.size() <= 63);

    // Verify labeled Prometheus output with # TYPE headers
    PrometheusTextExporter<8192> labeled(/*venue_id=*/7, /*emit_type_headers=*/true);
    TelemetryExporter::export_snapshot(platform, labeled);
    assert(!labeled.truncated());
    const std::string_view ltext = labeled.view();
    assert(ltext.find("# TYPE md_platform_health_live gauge") != std::string_view::npos);
    assert(ltext.find("md_platform_health_live{venue_id=\"7\"} 1.000000") != std::string_view::npos);
    assert(ltext.find("# TYPE md_platform_sequence_gaps_total counter") != std::string_view::npos);
    assert(ltext.find("md_platform_sequence_gaps_total{venue_id=\"7\"} 1") != std::string_view::npos);

    // Verify /healthz and /readyz HTTP status & JSON formatting
    std::array<char, 512> json_buf{};
    const auto h_ready = format_health_json(platform.health_status(), /*readiness_probe=*/true, json_buf);
    assert(h_ready.http_status == 200);
    assert(!h_ready.truncated);
    assert(std::string_view(json_buf.data(), h_ready.body_len).find("\"lifecycle\":\"ready\"") !=
           std::string_view::npos);

    platform.control().set_lifecycle(PlatformLifecycleState::Draining);
    const auto h_drain_live = format_health_json(platform.health_status(), /*readiness_probe=*/false, json_buf);
    const auto h_drain_ready = format_health_json(platform.health_status(), /*readiness_probe=*/true, json_buf);
    assert(h_drain_live.http_status == 200);   // Still live while draining
    assert(h_drain_ready.http_status == 503);  // Not ready during drain
}

void test_archive_ring_saturation_and_drain_reporting() {
    class FailingSink final : public md::archive::IObjectSink {
    public:
        bool put_segment(std::uint64_t, const std::byte*, std::size_t) noexcept override {
            return false;
        }
    };

    // 1. Saturating archive ring without poll_archival increments archive_push_failures
    //    and exports it in /metrics.
    {
        FailingSink sink;
        MockReplay replay;
        MarketDataPlatform<2, 8, 8, 4, 1> platform(sink, replay, /*venue_id=*/1, /*hot_threshold=*/10000);
        for (std::uint64_t seq = 1; seq <= 20; ++seq) {
            CanonicalEnvelope env{};
            env.header.msg_type = MsgType::EquityL3;
            env.header.instrument_id = 100;
            env.header.venue_seq = seq;
            env.set_payload(EquityL3Payload{.order_id = seq, .price_ns = 100, .size = 10});
            platform.on_feed_packet(env, kFlagLineA, seq * 1000);
        }
        assert(platform.archive_push_failures() > 0);

        PrometheusTextExporter<8192> prom;
        TelemetryExporter::export_snapshot(platform, prom);
        assert(prom.view().find("md_platform_archive_push_failures_total ") != std::string_view::npos);
        assert(prom.view().find("md_platform_archive_push_failures_total 0\n") == std::string_view::npos);

        // Shutdown drain with failing sink must report archival NOT flushed.
        const auto drain = platform.graceful_shutdown_drain(
            30'000,
            [](const CanonicalEnvelope&) noexcept {},
            [](const CanonicalEnvelope&) noexcept {});
        assert(!drain.all_archival_flushed);
        assert(platform.telemetry().archive_stats.upload_failures > 0);
    }

    // 2. Polling archival while ingesting prevents archive_push_failures when sink succeeds.
    {
        MockSink sink;
        MockReplay replay;
        MarketDataPlatform<2, 8, 8, 4, 1> platform(sink, replay, /*venue_id=*/1, /*hot_threshold=*/10000);
        for (std::uint64_t seq = 1; seq <= 20; ++seq) {
            CanonicalEnvelope env{};
            env.header.msg_type = MsgType::EquityL3;
            env.header.instrument_id = 100;
            env.header.venue_seq = seq;
            env.set_payload(EquityL3Payload{.order_id = seq, .price_ns = 100, .size = 10});
            platform.on_feed_packet(env, kFlagLineA, seq * 1000);
            platform.poll_archival(seq * 1000);
        }
        assert(platform.archive_push_failures() == 0);
        const auto drain = platform.graceful_shutdown_drain(
            30'000,
            [](const CanonicalEnvelope&) noexcept {},
            [](const CanonicalEnvelope&) noexcept {});
        assert(drain.all_archival_flushed);
    }
}

}  // namespace

int main() {
    test_prometheus_export();
    test_archive_ring_saturation_and_drain_reporting();
    std::cout << "All C++20 metrics export checks passed!\n";
    return 0;
}
