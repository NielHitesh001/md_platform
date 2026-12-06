#include "platform_config.hpp"
#include "platform_version.hpp"

#include <cassert>
#include <cstring>
#include <iostream>
#include <string_view>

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
        bad.archive_max_bytes_per_sec = 64;  // Smaller than sizeof(CanonicalEnvelope)
        assert(bad.validate().error == ConfigError::DangerousRateLimit);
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

    PlatformConfig<4> mismatch;
    mismatch.shared_partitions = 4;
    MockSink sink;
    MockReplay replay;
    MarketDataPlatform<2, 32, 32, 2, 1> platform(sink, replay);
    RecordingPinningPolicy<8> pinning;
    const auto res = deploy_startup_config(platform, mismatch, pinning);
    assert(!res.valid);
    assert(res.error == ConfigError::PartitionCountMismatch);
    assert(!res.message.empty());

    PlatformConfig<4> valid_cfg;
    FailingPinningPolicy fail_pin;
    const auto pin_res = deploy_startup_config(platform, valid_cfg, fail_pin);
    assert(!pin_res.valid);
    assert(pin_res.error == ConfigError::AffinityBindingFailed);

    static_assert(md::version::is_contract_compatible(1, 0));
    static_assert(!md::version::is_contract_compatible(2, 0));
    static_assert(!md::version::is_contract_compatible(1, 99));
}

}  // namespace

int main() {
    test_kv_parser_and_startup_deployment();
    test_validation_rejects_invalid_configs();
    std::cout << "All C++20 configuration & deployment checks passed!\n";
    return 0;
}
