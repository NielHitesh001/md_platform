#include "metrics_exporter.hpp"
#include "platform_config.hpp"
#include "platform_version.hpp"
#include "s3_object_sink.hpp"

#include <cstdint>
#include <fstream>
#include <iostream>
#include <memory>
#include <string>
#include <string_view>

namespace {

class StdoutBackoff final : public md::archive::IBackoffPolicy {
public:
    void wait_ns(std::uint64_t) noexcept override {}
};

class NoopS3Transport final : public md::archive::IS3Transport {
public:
    md::archive::PutObjectStatus put_object(const char*,
                                            const char*,
                                            const std::byte*,
                                            std::size_t) noexcept override {
        return md::archive::PutObjectStatus::Ok;
    }
};

class NoopReplayClient final : public md::recovery::IReplayClient {
public:
    bool request_replay(const md::recovery::ReplayRequest&) noexcept override { return true; }
};

constexpr std::string_view kDefaultConfig = R"(
venue_id = 1
hot_symbol_threshold = 5000
conflation_interval_ns = 100000000
archive_max_bytes_per_sec = 50000000
archive_max_iops_per_sec = 5000
numa_node = 0
base_core = 2
shared_partitions = 2
fast_lane_partitions = 1
s3_bucket = md-prod-archive
s3_prefix = segments/v1
s3_max_retries = 3
entitlement = 100:1:1:1:4:3
)";

}  // namespace

int main(int argc, char** argv) {
    std::string config_storage;
    std::string_view config_view = kDefaultConfig;
    bool print_metrics = false;

    for (int i = 1; i < argc; ++i) {
        const std::string_view arg(argv[i]);
        if (arg == "--config" && i + 1 < argc) {
            std::ifstream in(argv[++i]);
            if (!in) {
                std::cerr << "Failed to open config file\n";
                return 1;
            }
            config_storage.assign(std::istreambuf_iterator<char>(in),
                                  std::istreambuf_iterator<char>());
            config_view = config_storage;
        } else if (arg == "--metrics") {
            print_metrics = true;
        } else if (arg == "--version") {
            std::cout << "md_runtime " << md::version::kLibraryVersion
                      << " (contract v" << md::version::kContractVersion
                      << ", wire v" << md::version::kCanonicalWireVersion << ")\n";
            return 0;
        }
    }

    md::config::PlatformConfig<64> cfg;
    if (!md::config::parse_config_kv(config_view, cfg)) {
        std::cerr << "Invalid configuration syntax\n";
        return 1;
    }

    const auto pre_check = cfg.validate();
    if (!pre_check.valid) {
        std::cerr << "Configuration validation failed (code="
                  << static_cast<int>(pre_check.error) << "): " << pre_check.message << "\n";
        return 1;
    }

    using PlatformT = md::platform::MarketDataPlatform<2, 1024, 1024, 64, 1>;
    if (cfg.shared_partitions != 2 || cfg.fast_lane_partitions != 1) {
        std::cerr << "Configuration validation failed (code="
                  << static_cast<int>(md::config::ConfigError::PartitionCountMismatch)
                  << "): "
                  << md::config::config_error_to_string(
                         md::config::ConfigError::PartitionCountMismatch)
                  << "\n";
        return 1;
    }

    NoopS3Transport s3_transport;
    StdoutBackoff backoff;
    md::archive::S3ObjectSink sink(s3_transport, backoff, cfg.s3_config);
    NoopReplayClient replay;

    auto platform = std::make_unique<PlatformT>(
        sink,
        replay,
        cfg.venue_id,
        cfg.hot_symbol_threshold,
        cfg.archive_max_bytes_per_sec,
        cfg.archive_max_iops_per_sec,
        cfg.conflation_interval_ns);

    md::platform::RecordingPinningPolicy<16> pinning;
    const auto deploy_res = md::config::deploy_startup_config(*platform, cfg, pinning);
    if (!deploy_res.valid) {
        std::cerr << "Startup deployment validation failed (code="
                  << static_cast<int>(deploy_res.error) << "): " << deploy_res.message << "\n";
        return 1;
    }

    const auto health = platform->health_status();
    std::cout << "MarketDataPlatform runtime ready: live=" << (health.live ? "true" : "false")
              << " ready=" << (health.ready ? "true" : "false")
              << " pinned_partitions=" << pinning.applied_count() << "\n";

    if (print_metrics) {
        md::control::PrometheusTextExporter<8192> prom;
        md::control::TelemetryExporter::export_snapshot(*platform, prom);
        std::cout << prom.view();
    }

    const auto drain = platform->graceful_shutdown_drain(
        1'000'000'000ULL,
        [](const md::hotpath::CanonicalEnvelope&) noexcept {},
        [](const md::hotpath::CanonicalEnvelope&) noexcept {});
    std::cout << "Graceful shutdown complete: rings_empty="
              << (drain.all_rings_empty ? "true" : "false")
              << " archival_flushed=" << (drain.all_archival_flushed ? "true" : "false") << "\n";
    return 0;
}
