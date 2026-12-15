#include "platform_config.hpp"
#include "platform_version.hpp"
#include "runtime_http_server.hpp"

#include <arpa/inet.h>
#include <cassert>
#include <cstring>
#include <iostream>
#include <netinet/in.h>
#include <string>
#include <string_view>
#include <sys/socket.h>
#include <unistd.h>

using namespace md::config;
using namespace md::hotpath;
using namespace md::dist;
using namespace md::archive;
using namespace md::recovery;
using namespace md::platform;

namespace {

class MockSink final : public IObjectSink {
public:
    bool put_segment(std::uint64_t, const std::byte*, std::size_t) noexcept override { return true; }
};

class MockReplay final : public IReplayClient {
public:
    bool request_replay(const ReplayRequest&) noexcept override { return true; }
};

void test_kv_parser_and_startup_deployment() {
    constexpr std::string_view kConfigText = R"(
# Deployment configuration for Equities Venue 7
venue_id = 7
hot_symbol_threshold = 2500
conflation_interval_ns = 50000000
archive_max_bytes_per_sec = 25000000
archive_max_iops_per_sec = 2000
numa_node = 1
base_core = 8
shared_partitions = 2
fast_lane_partitions = 2
feed_port = 15000
replay_server_ip = 127.0.0.1
replay_port = 16000
replay_session = NASDAQTEST
s3_bucket = prod-md-archive
s3_prefix = equities/nyse
s3_max_retries = 5
entitlement = 100:1:7:1:4:3
entitlement = 200:2:7:1:3:1
)";

    PlatformConfig<16> cfg;
    assert(parse_config_kv(kConfigText, cfg));
    assert(cfg.validate().valid);
    assert(cfg.venue_id == 7);
    assert(cfg.hot_symbol_threshold == 2500);
    assert(cfg.conflation_interval_ns == 50'000'000ULL);
    assert(cfg.numa_node == 1);
    assert(cfg.base_core == 8);
    assert(std::strcmp(cfg.s3_config.bucket.data(), "prod-md-archive") == 0);
    assert(std::strcmp(cfg.s3_config.prefix.data(), "equities/nyse") == 0);
    assert(cfg.s3_config.max_retries == 5);
    assert(cfg.initial_entitlement_count == 2);
    assert(cfg.feed_port == 15000);
    assert(std::strcmp(cfg.replay_server_ip.data(), "127.0.0.1") == 0);
    assert(cfg.replay_port == 16000);
    assert(std::strcmp(cfg.replay_session.data(), "NASDAQTEST") == 0);

    MockSink sink;
    MockReplay replay;
    MarketDataPlatform<2, 64, 64, 4, 2> platform(
        sink,
        replay,
        cfg.venue_id,
        cfg.hot_symbol_threshold,
        cfg.archive_max_bytes_per_sec,
        cfg.archive_max_iops_per_sec,
        cfg.conflation_interval_ns);

    RecordingPinningPolicy<16> pinning;
    const auto deploy_res = deploy_startup_config(platform, cfg, pinning);
    assert(deploy_res.valid);
    assert(pinning.applied_count() == 4);
    assert(pinning.applied(0).numa_node == 1);
    assert(pinning.applied(0).cpu_core == 8);
    assert(pinning.applied(3).cpu_core == 11);
    assert(pinning.applied(3).role == ThreadRole::TickerPlantFastLane);

    assert(platform.conflator().interval_ns() == 50'000'000ULL);
    assert(platform.gateway()
               .authorize_subscription(EntitlementKey{100, 1, 7, AssetClass::Equity},
                                       DeliveryMode::UnconflatedRealTime,
                                       DepthLevel::L3)
               .allowed);
    assert(!platform.gateway()
                .authorize_subscription(EntitlementKey{200, 2, 7, AssetClass::Equity},
                                        DeliveryMode::UnconflatedRealTime,
                                        DepthLevel::L1)
                .allowed);
}

class FailingPinningPolicy final : public IThreadPinningPolicy {
public:
    bool apply_current_thread(const CpuAffinitySpec&) noexcept override { return false; }
};

void test_validation_rejects_invalid_configs() {
    {
        PlatformConfig<4> bad;
        bad.venue_id = 0;
        const auto v = bad.validate();
        assert(!v.valid);
        assert(v.error == ConfigError::InvalidVenueId);
        assert(!v.message.empty());
    }
    {
        PlatformConfig<4> bad;
        bad.hot_symbol_threshold = 0;
        assert(bad.validate().error == ConfigError::InvalidThreshold);
    }
    {
        PlatformConfig<4> bad;
        bad.conflation_interval_ns = 0;
        assert(bad.validate().error == ConfigError::InvalidConflationInterval);
        bad.conflation_interval_ns = 61'000'000'000ULL;
        assert(bad.validate().error == ConfigError::InvalidConflationInterval);
    }
    {
        PlatformConfig<4> bad;
        bad.archive_max_bytes_per_sec = 0;
        assert(bad.validate().error == ConfigError::InvalidRateLimit);
        bad.archive_max_bytes_per_sec = 64 * sizeof(md::hotpath::CanonicalEnvelope) - 1;
        assert(bad.validate().error == ConfigError::DangerousRateLimit);
        bad.archive_max_bytes_per_sec = 64 * sizeof(md::hotpath::CanonicalEnvelope);
        bad.s3_config.bucket = {"test-bucket"};
        assert(bad.validate().valid);
        bad.archive_max_bytes_per_sec = 10'000'000ULL;
        bad.archive_max_iops_per_sec = 20'000'000ULL;
        assert(bad.validate().error == ConfigError::DangerousRateLimit);
    }
    {
        PlatformConfig<4> bad;
        bad.shared_partitions = 0;
        assert(bad.validate().error == ConfigError::InvalidPartitionCount);
        bad.shared_partitions = 65;
        assert(bad.validate().error == ConfigError::DangerousPartitionCount);
    }
    {
        PlatformConfig<4> bad;
        bad.numa_node = -2;
        assert(bad.validate().error == ConfigError::InvalidAffinity);
        bad.numa_node = 0;
        bad.base_core = 1022;  // 1022 + 3 partitions > 1024
        assert(bad.validate().error == ConfigError::InvalidAffinity);
    }
    {
        PlatformConfig<4> bad;
        bad.s3_config.bucket[0] = '\0';
        assert(bad.validate().error == ConfigError::InvalidS3Config);
        bad.s3_config.bucket = {"md-archive"};
        bad.s3_config.max_retries = 32;
        assert(bad.validate().error == ConfigError::InvalidS3Config);
    }
    {
        PlatformConfig<4> bad;
        bad.force_exit_timeout_ms = 0;
        assert(bad.validate().error == ConfigError::InvalidTimeout);
        bad.force_exit_timeout_ms = static_cast<std::uint64_t>(INT64_MAX) + 1;
        assert(bad.validate().error == ConfigError::InvalidTimeout);
    }
    {
        PlatformConfig<4> bad;
        bad.replay_port = 16000;
        bad.replay_server_ip = {"127.0.0.1"};
        bad.s3_config.bucket = {"test-bucket"};
        assert(bad.validate().error == ConfigError::InvalidReplayEndpoint);
        bad.feed_port = 15000;
        assert(bad.validate().valid);
    }
    {
        std::array<char, 64> dst{};
        assert(!detail::copy_cstr(dst, std::string(64, 'x')));
        assert(dst.back() == '\0');
        md::dist::EntitlementRule rule{};
        assert(!detail::parse_entitlement_spec("1:2:3:1:4:200", rule));
        assert(!detail::parse_entitlement_spec("1:2:3:1:200:3", rule));
    }

    PlatformConfig<4> mismatch;
    mismatch.shared_partitions = 4;
    mismatch.s3_config.bucket = {"test-bucket"};
    MockSink sink;
    MockReplay replay;
    MarketDataPlatform<2, 32, 32, 2, 1> platform(sink, replay);
    RecordingPinningPolicy<8> pinning;
    const auto res = deploy_startup_config(platform, mismatch, pinning);
    assert(!res.valid);
    assert(res.error == ConfigError::PartitionCountMismatch);
    assert(!res.message.empty());

    PlatformConfig<4> valid_cfg;
    valid_cfg.s3_config.bucket = {"test-bucket"};
    FailingPinningPolicy fail_pin;
    const auto pin_res = deploy_startup_config(platform, valid_cfg, fail_pin);
    assert(!pin_res.valid);
    assert(pin_res.error == ConfigError::AffinityBindingFailed);

    static_assert(md::version::is_contract_compatible(1, 0));
    static_assert(!md::version::is_contract_compatible(2, 0));
    static_assert(!md::version::is_contract_compatible(1, 99));
}

void test_strict_kv_and_runtime_safety() {
    std::array<char, 256> err{};

    // 1. Unknown key rejected
    {
        PlatformConfig<8> cfg;
        const auto r = parse_config_kv_detailed("cpu_afinity = 2\n", cfg, err);
        assert(!r.valid);
        assert(r.error == ConfigError::UnknownConfigKey);
    }

    // 2. Duplicate key rejected (except entitlement)
    {
        PlatformConfig<8> cfg;
        const auto r = parse_config_kv_detailed("venue_id = 1\nvenue_id = 2\n", cfg, err);
        assert(!r.valid);
        assert(r.error == ConfigError::DuplicateConfigKey);
    }

    // 3. Dotted per-partition keys + safety validation
    {
        PlatformConfig<8> cfg;
        constexpr std::string_view kDotted = R"(
contract_version = 1.0
venue_id = 1
s3_bucket = md-prod
s3_prefix = v1
shared_partitions = 2
fast_lane_partitions = 1
partition.0.cpu = 1
partition.1.cpu = 2
partition.2.cpu = 3
partition.2.numa_node = 0
)";
        assert(parse_config_kv_detailed(kDotted, cfg, err).valid);
        assert(cfg.effective_partition_cpu(0) == 1);
        assert(cfg.effective_partition_cpu(1) == 2);
        assert(cfg.effective_partition_cpu(2) == 3);
        assert(cfg.effective_partition_numa(2) == 0);
        assert(validate_runtime_safety(cfg, /*available_cores=*/8, /*nic_numa_node=*/0, err).valid);

        // Nonexistent core
        assert(validate_runtime_safety(cfg, /*available_cores=*/2, /*nic_numa_node=*/0, err).error ==
               ConfigError::NonexistentCpuCore);

        // NUMA mismatch
        assert(validate_runtime_safety(cfg, /*available_cores=*/8, /*nic_numa_node=*/1, err).error ==
               ConfigError::NumaNodeMismatch);
    }

    // 4. Overlapping CPU core pinning rejected unless overridden
    {
        PlatformConfig<8> cfg;
        constexpr std::string_view kOverlap = R"(
s3_bucket = md-prod
s3_prefix = v1
partition.0.cpu = 2
partition.1.cpu = 2
)";
        assert(parse_config_kv_detailed(kOverlap, cfg, err).valid);
        assert(validate_runtime_safety(cfg, 8, -1, err).error == ConfigError::OverlappingCpuAffinity);
        cfg.allow_overlapping_cores = true;
        assert(validate_runtime_safety(cfg, 8, -1, err).valid);
    }

    // 5. Contract version mismatch
    {
        PlatformConfig<8> cfg;
        assert(parse_config_kv_detailed("contract_version = 2.0\ns3_bucket = b\ns3_prefix = p\n", cfg, err).valid);
        assert(validate_runtime_safety(cfg, 8, -1, err).error == ConfigError::ContractVersionMismatch);
    }
}

std::string http_get_local(std::uint16_t port, const char* path, const char* method = "GET") {
    const int fd = ::socket(AF_INET, SOCK_STREAM, 0);
    assert(fd >= 0);
    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(port);
    assert(::inet_pton(AF_INET, "127.0.0.1", &addr.sin_addr) == 1);
    assert(::connect(fd, reinterpret_cast<const sockaddr*>(&addr), sizeof(addr)) == 0);

    const std::string req = std::string(method) + " " + path +
                            " HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n";
    assert(::send(fd, req.data(), req.size(), 0) == static_cast<ssize_t>(req.size()));

    std::string resp;
    std::array<char, 4096> buf{};
    for (;;) {
        const ssize_t n = ::recv(fd, buf.data(), buf.size(), 0);
        if (n <= 0) break;
        resp.append(buf.data(), static_cast<std::size_t>(n));
    }
    ::close(fd);
    return resp;
}

void test_runtime_http_server() {
    MockSink sink;
    MockReplay replay;
    MarketDataPlatform<2, 64, 64, 4, 1> platform(sink, replay, /*venue_id=*/7);

    std::atomic<bool> feed_conn{true};
    std::atomic<std::uint64_t> unrec_gaps{0};
    md::ingest::IngestStats stats{};
    stats.packets_received = 42;

    md::runtime::RuntimeHttpServer srv;
    assert(srv.start("127.0.0.1", 0, platform, &stats, &feed_conn, &unrec_gaps, 7));
    const std::uint16_t port = srv.bound_port();
    assert(port != 0);

    const auto hz = http_get_local(port, "/healthz");
    assert(hz.find("200 OK") != std::string::npos);
    assert(hz.find("\"live\":true") != std::string::npos);

    const auto rz = http_get_local(port, "/readyz");
    assert(rz.find("200 OK") != std::string::npos);
    assert(rz.find("\"ready\":true") != std::string::npos);

    // A replay gap is tracked but does not make readiness permanently fail when replay is unavailable.
    unrec_gaps.store(1, std::memory_order_release);
    const auto rz_gap = http_get_local(port, "/readyz");
    assert(rz_gap.find("200 OK") != std::string::npos);
    assert(rz_gap.find("\"ready\":true") != std::string::npos);

    const auto mx = http_get_local(port, "/metrics?format=prometheus");
    assert(mx.find("200 OK") != std::string::npos);
    assert(mx.find("md_platform_ingest_packets_received_total{venue_id=\"7\"} 42") != std::string::npos);
    assert(mx.find("md_platform_order_table_overflows_total{venue_id=\"7\"} 0") != std::string::npos);
    assert(mx.find("md_platform_unrecovered_gaps{venue_id=\"7\"} 1.000000") != std::string::npos);
    const auto post = http_get_local(port, "/healthz", "POST");
    assert(post.find("405 Method Not Allowed") != std::string::npos);

    srv.stop();
}

}  // namespace

int main() {
    test_kv_parser_and_startup_deployment();
    test_validation_rejects_invalid_configs();
    test_strict_kv_and_runtime_safety();
    test_runtime_http_server();
    std::cout << "All C++20 configuration & deployment checks passed!\n";
    return 0;
}
