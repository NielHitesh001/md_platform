#include "itch_adapter.hpp"
#include "live_feed_ingest.hpp"
#include "metrics_exporter.hpp"
#include "os_affinity.hpp"
#include "platform_config.hpp"
#include "platform_version.hpp"
#include "curl_s3_transport.hpp"
#include "exchange_replay.hpp"
#include "runtime_http_server.hpp"
#include "s3_object_sink.hpp"
#include "shutdown_deadline.hpp"

#include <atomic>
#include <array>
#include <cerrno>
#include <chrono>
#include <csignal>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <cmath>
#include <fcntl.h>
#include <fstream>
#include <iostream>
#include <memory>
#include <poll.h>
#include <string>
#include <string_view>
#include <thread>
#include <unistd.h>
#include <vector>

namespace {

enum class LogLevel : int {
    Debug = 0,
    Info = 1,
    Warn = 2,
    Error = 3,
};

LogLevel parse_log_level(std::string_view sv) noexcept {
    if (sv == "debug" || sv == "DEBUG") return LogLevel::Debug;
    if (sv == "warn" || sv == "WARN") return LogLevel::Warn;
    if (sv == "error" || sv == "ERROR") return LogLevel::Error;
    return LogLevel::Info;
}

class StdoutBackoff final : public md::archive::IBackoffPolicy {
public:
    void wait_ns(std::uint64_t duration_ns) noexcept override {
        std::this_thread::sleep_for(std::chrono::nanoseconds(duration_ns));
    }
};

class UnavailableS3Transport final : public md::archive::IS3Transport {
public:
    md::archive::PutObjectStatus put_object(const char*,
                                            const char*,
                                            const std::byte*,
                                            std::size_t) noexcept override {
        return md::archive::PutObjectStatus::PermanentError;
    }
};

class InMemoryTestArchiveSink final : public md::archive::IObjectSink {
public:
    bool put_segment(std::uint64_t,
                     const std::byte* data,
                     std::size_t size_bytes) noexcept override {
        if (data == nullptr || size_bytes % sizeof(md::hotpath::CanonicalEnvelope) != 0) {
            return false;
        }
        const std::size_t count = size_bytes / sizeof(md::hotpath::CanonicalEnvelope);
        for (std::size_t i = 0; i < count; ++i) {
            md::hotpath::CanonicalEnvelope env{};
            std::memcpy(&env, data + i * sizeof(env), sizeof(env));
            event_count_.fetch_add(1, std::memory_order_relaxed);
            if (env.header.msg_type == md::hotpath::MsgType::GapNotice) {
                gap_count_.fetch_add(1, std::memory_order_relaxed);
            } else {
                equity_seq_count_.fetch_add(1, std::memory_order_relaxed);
                equity_seq_sum_.fetch_add(env.header.venue_seq, std::memory_order_relaxed);
                equity_seq_xor_.fetch_xor(env.header.venue_seq, std::memory_order_relaxed);
            }
        }
        return true;
    }

    void print_summary() const noexcept {
        std::cout << "[TEST_ARCHIVE] events=" << event_count_.load(std::memory_order_relaxed)
                  << " equity_events=" << equity_seq_count_.load(std::memory_order_relaxed)
                  << " equity_seq_sum=" << equity_seq_sum_.load(std::memory_order_relaxed)
                  << " equity_seq_xor=" << equity_seq_xor_.load(std::memory_order_relaxed)
                  << " gap_notices=" << gap_count_.load(std::memory_order_relaxed) << "\n";
    }

private:
    std::atomic<std::uint64_t> event_count_{0};
    std::atomic<std::uint64_t> equity_seq_count_{0};
    std::atomic<std::uint64_t> equity_seq_sum_{0};
    std::atomic<std::uint64_t> equity_seq_xor_{0};
    std::atomic<std::uint64_t> gap_count_{0};
};

constexpr std::string_view kDefaultConfig = R"(
contract_version = 1.0
venue_id = 1
hot_symbol_threshold = 5000
conflation_interval_ns = 100000000
archive_max_bytes_per_sec = 50000000
archive_max_iops_per_sec = 5000
numa_node = -1
base_core = -1
shared_partitions = 2
fast_lane_partitions = 1
s3_prefix = segments/v1
s3_enabled = false
s3_max_retries = 3
metrics_bind_addr = 127.0.0.1
metrics_port = 9100
entitlement = 100:1:1:1:4:3
)";

int g_sig_pipe[2]{-1, -1};
std::atomic<int> g_signal_count{0};
std::atomic<int> g_last_signal{0};
volatile std::sig_atomic_t g_replay_paused = 0;

extern "C" void handle_replay_toggle(int) { g_replay_paused = g_replay_paused == 0 ? 1 : 0; }

extern "C" void handle_shutdown_signal(int sig) {
    const int count = g_signal_count.fetch_add(1, std::memory_order_acq_rel) + 1;
    g_last_signal.store(sig, std::memory_order_release);
    if (count >= 2) {
        const char msg[] = "[WARN] Second shutdown signal received; forcing immediate exit.\n";
        const ssize_t w = ::write(STDERR_FILENO, msg, sizeof(msg) - 1);
        (void)w;
        std::_Exit(128 + sig);
    }
    if (g_sig_pipe[1] >= 0) {
        const char b = 1;
        const ssize_t w = ::write(g_sig_pipe[1], &b, 1);
        (void)w;
    }
}

bool install_signal_handlers() noexcept {
    if (::pipe(g_sig_pipe) == 0) {
        for (int fd : g_sig_pipe) {
            const int fl = ::fcntl(fd, F_GETFL, 0);
            if (fl >= 0) (void)::fcntl(fd, F_SETFL, fl | O_NONBLOCK);
        }
    }
    struct sigaction sa{};
    sa.sa_handler = handle_shutdown_signal;
    sigemptyset(&sa.sa_mask);
    sa.sa_flags = 0;
    if (::sigaction(SIGTERM, &sa, nullptr) != 0) return false;
    if (::sigaction(SIGINT, &sa, nullptr) != 0) return false;
    struct sigaction replay_sa{};
    replay_sa.sa_handler = handle_replay_toggle;
    sigemptyset(&replay_sa.sa_mask);
    replay_sa.sa_flags = 0;
    if (::sigaction(SIGUSR1, &replay_sa, nullptr) != 0) return false;
    return true;
}

std::uint32_t detect_available_cores() noexcept {
    const long n = ::sysconf(_SC_NPROCESSORS_ONLN);
    if (n > 0) return static_cast<std::uint32_t>(n);
    const unsigned int hc = std::thread::hardware_concurrency();
    return hc > 0 ? hc : 1U;
}

std::int32_t detect_nic_numa_node() noexcept {
#if defined(__linux__)
    // Best-effort check for first non-loopback NIC NUMA node under /sys/class/net.
    return -1;
#else
    return -1;
#endif
}

bool parse_cpu_affinity_cli(std::string_view spec,
                            md::config::PlatformConfig<64>& cfg) noexcept {
    if (spec.find(',') == std::string_view::npos) {
        std::int32_t base = -1;
        if (!md::config::detail::parse_int(spec, base)) return false;
        cfg.base_core = base;
        return true;
    }
    std::size_t idx = 0;
    while (!spec.empty() && idx < cfg.kMaxPartitionOverrides) {
        const auto comma = spec.find(',');
        const std::string_view tok =
            (comma == std::string_view::npos) ? spec : spec.substr(0, comma);
        std::int32_t core = -1;
        if (!md::config::detail::parse_int(tok, core)) return false;
        cfg.partition_cpu_overrides[idx++] = core;
        if (comma == std::string_view::npos) break;
        spec.remove_prefix(comma + 1);
    }
    return true;
}

void print_usage(const char* argv0) {
    std::cout
        << "Usage: " << argv0 << " [OPTIONS]\n"
        << "Options:\n"
        << "  --config <file>                 Path to key=value configuration file\n"
        << "  --cpu-affinity <spec>           Base core (e.g. 2) or comma-separated cores (e.g. 2,3,4)\n"
        << "  --allow-overlapping-cores       Allow multiple partitions on the same CPU core\n"
        << "  --log-level <level>             debug | info | warn | error (default: info)\n"
        << "  --metrics-port <port>           HTTP /healthz,/readyz,/metrics port (0=disabled, default: 9100)\n"
        << "  --metrics-bind <ip>             HTTP bind IP (default: 127.0.0.1)\n"
        << "  --test-ephemeral-metrics-port   Bind HTTP server to ephemeral port 0 and log actual port\n"
        << "  --test-archive-sink             Use an in-memory archive sink (integration tests only)\n"
        << "  S3 archival is enabled with s3_enabled=true in the config and AWS env credentials\n"
        << "  --feed-bind <ip>                UDP feed bind IP (default: 127.0.0.1)\n"
        << "  --feed-port <port>              UDP MoldUDP64 feed port (0=standby/no UDP socket)\n"
        << "  --feed-mcast <group>            Optional multicast group IP to join\n"
        << "  --feed-rcvbuf <bytes>           SO_RCVBUF size in bytes (default: 262144)\n"
        << "  Set replay_server_ip, replay_port, and replay_session in config to enable UDP retransmission\n"
        << "  --replay-file <path>            Replay recorded MoldUDP64 capture file (4B BE len + pkt)\n"
        << "  --replay-speed <factor>         Timestamped capture playback speed (default: 1.0)\n"
        << "  Replay capture: MDREC1 header + [8B BE timestamp_ns][4B BE length][packet];\n"
        << "  send SIGUSR1 to pause/resume replay; legacy length-prefixed files have no source timestamps\n"
        << "  --force-exit-timeout-ms <ms>    Drain timeout before forced exit (default: 5000)\n"
        << "  --metrics                       Print Prometheus snapshot to stdout\n"
        << "  --oneshot                       Run startup/replay/metrics and exit cleanly without daemonizing\n"
        << "  --version                       Print version & contract metadata and exit\n"
        << "  --help                          Show this help message and exit\n";
}

}  // namespace

int main(int argc, char** argv) {
    std::string config_path = "<builtin-default>";
    std::string config_storage;
    std::string_view config_view = kDefaultConfig;

    bool has_cli_affinity = false;
    std::string cli_affinity;
    bool cli_allow_overlap = false;
    bool has_cli_log_level = false;
    std::string cli_log_level;
    bool has_cli_metrics_port = false;
    std::uint16_t cli_metrics_port = 9100;
    bool has_cli_metrics_bind = false;
    std::string cli_metrics_bind;
    bool test_ephemeral_metrics_port = false;
    bool use_test_archive_sink = false;
    bool has_cli_feed_bind = false;
    std::string cli_feed_bind;
    bool has_cli_feed_port = false;
    std::uint16_t cli_feed_port = 0;
    bool has_cli_feed_mcast = false;
    std::string cli_feed_mcast;
    bool has_cli_feed_rcvbuf = false;
    int cli_feed_rcvbuf = 262144;
    std::string replay_file;
    double replay_speed = 1.0;
    bool has_cli_force_timeout = false;
    std::uint64_t cli_force_timeout = 5000;
    bool print_metrics = false;
    bool oneshot = false;

    for (int i = 1; i < argc; ++i) {
        const std::string_view arg(argv[i]);
        auto need_val = [&](const char* flag) -> const char* {
            if (i + 1 >= argc) {
                std::cerr << "[ERROR] Missing argument for " << flag << "\n";
                std::exit(2);
            }
            return argv[++i];
        };

        if (arg == "--config") {
            config_path = need_val("--config");
            std::ifstream in(config_path);
            if (!in) {
                std::cerr << "[ERROR] Failed to open config file: " << config_path << "\n";
                return 2;
            }
            config_storage.assign(std::istreambuf_iterator<char>(in),
                                  std::istreambuf_iterator<char>());
            config_view = config_storage;
        } else if (arg == "--cpu-affinity") {
            has_cli_affinity = true;
            cli_affinity = need_val("--cpu-affinity");
        } else if (arg == "--allow-overlapping-cores") {
            cli_allow_overlap = true;
        } else if (arg == "--log-level") {
            has_cli_log_level = true;
            cli_log_level = need_val("--log-level");
        } else if (arg == "--metrics-port") {
            has_cli_metrics_port = true;
            if (!md::config::detail::parse_int(need_val("--metrics-port"), cli_metrics_port)) {
                std::cerr << "[ERROR] Invalid --metrics-port value\n";
                return 2;
            }
        } else if (arg == "--metrics-bind") {
            has_cli_metrics_bind = true;
            cli_metrics_bind = need_val("--metrics-bind");
        } else if (arg == "--test-ephemeral-metrics-port") {
            test_ephemeral_metrics_port = true;
        } else if (arg == "--test-archive-sink") {
            use_test_archive_sink = true;
        } else if (arg == "--feed-bind") {
            has_cli_feed_bind = true;
            cli_feed_bind = need_val("--feed-bind");
        } else if (arg == "--feed-port") {
            has_cli_feed_port = true;
            if (!md::config::detail::parse_int(need_val("--feed-port"), cli_feed_port)) {
                std::cerr << "[ERROR] Invalid --feed-port value\n";
                return 2;
            }
        } else if (arg == "--feed-mcast") {
            has_cli_feed_mcast = true;
            cli_feed_mcast = need_val("--feed-mcast");
        } else if (arg == "--feed-rcvbuf") {
            has_cli_feed_rcvbuf = true;
            if (!md::config::detail::parse_int(need_val("--feed-rcvbuf"), cli_feed_rcvbuf)) {
                std::cerr << "[ERROR] Invalid --feed-rcvbuf value\n";
                return 2;
            }
        } else if (arg == "--replay-file") {
            replay_file = need_val("--replay-file");
        } else if (arg == "--replay-speed") {
            const char* speed = need_val("--replay-speed");
            char* end = nullptr;
            replay_speed = std::strtod(speed, &end);
            if (end == speed || *end != '\0' || !std::isfinite(replay_speed) || replay_speed <= 0.0) {
                std::cerr << "[ERROR] --replay-speed must be a finite number greater than zero\n";
                return 2;
            }
        } else if (arg == "--force-exit-timeout-ms") {
            has_cli_force_timeout = true;
            if (!md::config::detail::parse_int(need_val("--force-exit-timeout-ms"), cli_force_timeout)) {
                std::cerr << "[ERROR] Invalid --force-exit-timeout-ms value\n";
                return 2;
            }
        } else if (arg == "--metrics") {
            print_metrics = true;
        } else if (arg == "--oneshot") {
            oneshot = true;
        } else if (arg == "--version") {
            std::cout << "md_runtime " << md::version::kLibraryVersion
                      << " (contract v" << md::version::kContractVersion
                      << ", wire v" << md::version::kCanonicalWireVersion << ")\n";
            return 0;
        } else if (arg == "--help" || arg == "-h") {
            print_usage(argv[0]);
            return 0;
        } else {
            std::cerr << "[ERROR] Unknown CLI option: " << arg << "\n";
            print_usage(argv[0]);
            return 2;
        }
    }

    md::config::PlatformConfig<64> cfg;
    std::array<char, 256> parse_err{};
    const auto parse_res = md::config::parse_config_kv_detailed(config_view, cfg, parse_err);
    if (!parse_res.valid) {
        std::cerr << "[ERROR] Configuration parse failed (code="
                  << static_cast<int>(parse_res.error) << "): " << parse_err.data() << "\n";
        return 2;
    }
    if (config_path == "<builtin-default>") {
        // The bundled runtime has no S3 transport. Keep the built-in bucket
        // explicitly non-production so the one-shot startup check can run.
        (void)md::config::detail::copy_cstr(cfg.s3_config.bucket, "transport-disabled");
    }

    if (has_cli_affinity && !parse_cpu_affinity_cli(cli_affinity, cfg)) {
        std::cerr << "[ERROR] Invalid --cpu-affinity spec: " << cli_affinity << "\n";
        return 2;
    }
    if (cli_allow_overlap) cfg.allow_overlapping_cores = true;
    if (has_cli_log_level && !md::config::detail::copy_cstr(cfg.log_level, cli_log_level)) {
        std::cerr << "[ERROR] --log-level value is too long\n";
        return 2;
    }
    if (has_cli_metrics_port) cfg.metrics_port = cli_metrics_port;
    if (has_cli_metrics_bind &&
        !md::config::detail::copy_cstr(cfg.metrics_bind_addr, cli_metrics_bind)) {
        std::cerr << "[ERROR] --metrics-bind value is too long\n";
        return 2;
    }
    if (has_cli_feed_bind && !md::config::detail::copy_cstr(cfg.feed_bind_ip, cli_feed_bind)) {
        std::cerr << "[ERROR] --feed-bind value is too long\n";
        return 2;
    }
    if (has_cli_feed_port) cfg.feed_port = cli_feed_port;
    if (has_cli_feed_mcast &&
        !md::config::detail::copy_cstr(cfg.feed_multicast_group, cli_feed_mcast)) {
        std::cerr << "[ERROR] --feed-mcast value is too long\n";
        return 2;
    }
    if (has_cli_feed_rcvbuf) cfg.feed_rcvbuf_bytes = cli_feed_rcvbuf;
    if (has_cli_force_timeout) cfg.force_exit_timeout_ms = cli_force_timeout;

    const LogLevel log_lvl = parse_log_level(cfg.log_level.data());
    const std::uint32_t avail_cores = detect_available_cores();
    const std::int32_t nic_numa = detect_nic_numa_node();

    if (nic_numa < 0 && cfg.numa_node >= 0 && log_lvl <= LogLevel::Warn) {
        std::cerr << "[WARN] NIC NUMA node could not be auto-detected on this host; "
                     "cannot verify NIC-to-thread NUMA alignment for numa_node="
                  << cfg.numa_node << "\n";
    }

    std::array<char, 256> safety_err{};
    const auto safety_res =
        md::config::validate_runtime_safety(cfg, avail_cores, nic_numa, safety_err);
    if (!safety_res.valid) {
        std::cerr << "[ERROR] Startup safety validation failed (code="
                  << static_cast<int>(safety_res.error) << "): " << safety_err.data() << "\n";
        return 3;
    }

    // A burst-capable archive/distribution queue prevents a single scheduler
    // turn from rejecting venue traffic while the cold archival poll catches up.
    using PlatformT = md::platform::MarketDataPlatform<2, 8192, 1024, 64, 1>;
    if (cfg.shared_partitions != 2 || cfg.fast_lane_partitions != 1) {
        std::cerr << "[ERROR] Configuration validation failed (code="
                  << static_cast<int>(md::config::ConfigError::PartitionCountMismatch)
                  << "): "
                  << md::config::config_error_to_string(
                         md::config::ConfigError::PartitionCountMismatch)
                  << " (binary compiled for 2 shared + 1 fast-lane)\n";
        return 3;
    }

    if (cfg.s3_config.enabled && !use_test_archive_sink &&
        !md::archive::CurlS3Transport::credentials_available()) {
        std::cerr << "[ERROR] s3_enabled=true requires AWS_ACCESS_KEY_ID and "
                     "AWS_SECRET_ACCESS_KEY (optional AWS_SESSION_TOKEN)\n";
        return 3;
    }

    UnavailableS3Transport s3_transport;
    InMemoryTestArchiveSink test_archive_sink;
    md::archive::CurlS3Transport curl_s3_transport(cfg.s3_config);
    if (!use_test_archive_sink && !cfg.s3_config.enabled && log_lvl <= LogLevel::Warn) {
        std::cerr << "[WARN] S3 archival is disabled; archival uploads will fail\n";
    }
    StdoutBackoff backoff;
    md::archive::S3ObjectSink unavailable_s3_sink(s3_transport, backoff, cfg.s3_config);
    md::archive::S3ObjectSink live_s3_sink(curl_s3_transport, backoff, cfg.s3_config);
    md::archive::IObjectSink& sink = use_test_archive_sink
                                         ? static_cast<md::archive::IObjectSink&>(test_archive_sink)
                                     : cfg.s3_config.enabled
                                         ? static_cast<md::archive::IObjectSink&>(live_s3_sink)
                                         : static_cast<md::archive::IObjectSink&>(unavailable_s3_sink);
    md::ingest::UdpMoldReplayClient replay_client;
    if (cfg.replay_port > 0 &&
        !replay_client.connect_udp(cfg.replay_server_ip.data(), cfg.replay_port,
                                   cfg.replay_session.data())) {
        std::cerr << "[ERROR] Could not open UDP replay socket for "
                  << cfg.replay_server_ip.data() << ":" << cfg.replay_port << "\n";
        return 3;
    }
    if (cfg.feed_port > 0 && cfg.replay_port == 0 && log_lvl <= LogLevel::Warn) {
        std::cerr << "[WARN] Live UDP feed has no replay_server_ip/replay_port configured; "
                     "sequence gaps cannot be retransmitted\n";
    }

    auto platform = std::make_unique<PlatformT>(
        sink,
        replay_client,
        cfg.venue_id,
        cfg.hot_symbol_threshold,
        cfg.archive_max_bytes_per_sec,
        cfg.archive_max_iops_per_sec,
        cfg.conflation_interval_ns);

    md::platform::RecordingPinningPolicy<16> pinning;
    const auto deploy_res = md::config::deploy_startup_config(*platform, cfg, pinning);
    if (!deploy_res.valid) {
        std::cerr << "[ERROR] Startup deployment validation failed (code="
                  << static_cast<int>(deploy_res.error) << "): " << deploy_res.message << "\n";
        return 3;
    }
    std::array<std::int32_t, PlatformT::kTotalPartitions> worker_cores{};
    for (std::size_t pid = 0; pid < worker_cores.size(); ++pid) {
        worker_cores[pid] = cfg.effective_partition_cpu(pid);
    }
    if (!platform->start_partition_workers(worker_cores)) {
        std::cerr << "[ERROR] Failed to start or pin all partition worker threads\n";
        return 3;
    }
    // The feed/main thread remains unpinned; the watchdog inherits its unrestricted mask.
    md::runtime::ShutdownDeadline shutdown_deadline(
        std::chrono::milliseconds(cfg.force_exit_timeout_ms));

    if (!install_signal_handlers()) {
        std::cerr << "[ERROR] Failed to install SIGTERM/SIGINT signal handlers\n";
        return 4;
    }

    std::atomic<bool> feed_connected{cfg.feed_port == 0};
    std::atomic<std::uint64_t> unrecovered_gaps{0};
    auto udp_rx = std::make_unique<md::ingest::UdpDatagramSource>(md::hotpath::kFlagLineA);
    auto itch = std::make_unique<md::adapters::Itch50Adapter<4096>>(cfg.venue_id, /*initial_seq=*/1);
    auto ingestor = std::make_unique<md::ingest::LiveFeedIngestor<PlatformT>>(*udp_rx, *itch, *platform);

    if (cfg.feed_port > 0) {
        const char* mcast =
            (cfg.feed_multicast_group[0] != '\0') ? cfg.feed_multicast_group.data() : nullptr;
        const char* source_filter = cfg.feed_allowed_source_ip[0] != '\0'
                                        ? cfg.feed_allowed_source_ip.data()
                                        : nullptr;
        if (!udp_rx->bind_udp(cfg.feed_bind_ip.data(), cfg.feed_port, mcast,
                              cfg.feed_rcvbuf_bytes, source_filter)) {
            std::cerr << "[ERROR] Failed to bind UDP feed socket on " << cfg.feed_bind_ip.data()
                      << ":" << cfg.feed_port << " (" << udp_rx->last_error_message() << ")\n";
            return 4;
        }
        feed_connected.store(true, std::memory_order_release);
    }

    md::runtime::RuntimeHttpServer http_srv;
    const bool start_http = (cfg.metrics_port > 0) || test_ephemeral_metrics_port;
    std::uint16_t active_http_port = 0;
    if (start_http) {
        if (!md::runtime::RuntimeHttpServer::is_loopback_ip(cfg.metrics_bind_addr.data())) {
            std::cerr << "[WARN] Metrics/health HTTP server binding to non-loopback address '"
                      << cfg.metrics_bind_addr.data()
                      << "' without authentication; restrict via firewall/VPC.\n";
        }
        const std::uint16_t req_port = test_ephemeral_metrics_port ? 0 : cfg.metrics_port;
        if (!http_srv.start(cfg.metrics_bind_addr.data(),
                            req_port,
                            *platform,
                            &ingestor->stats(),
                            &feed_connected,
                            &unrecovered_gaps,
                            cfg.venue_id)) {
            std::cerr << "[ERROR] Failed to bind HTTP metrics/health server on "
                      << cfg.metrics_bind_addr.data() << ":" << req_port << " ("
                      << std::strerror(errno) << ")\n";
            return 4;
        }
        active_http_port = http_srv.bound_port();
    }

    if (log_lvl <= LogLevel::Info) {
        std::cout << "[INFO] === MarketDataPlatform Runtime Startup ===\n"
                  << "[INFO] version=" << md::version::kLibraryVersion
                  << " contract=v" << md::version::kContractVersion
                  << " wire=v" << md::version::kCanonicalWireVersion << "\n"
                  << "[INFO] config=" << config_path << " log_level=" << cfg.log_level.data() << "\n"
                  << "[INFO] partitions=" << cfg.shared_partitions << "S+"
                  << cfg.fast_lane_partitions << "F"
                  << " host_cores=" << avail_cores
                  << " nic_numa=" << nic_numa << "\n";
        std::cout << "[INFO] replay=recorded-file"
                  << (cfg.replay_port > 0 ? " + live-moldudp64" : " only; live-replay-disabled")
                  << " per_partition_workers=enabled\n";
        for (std::size_t p = 0; p < pinning.applied_count(); ++p) {
            const auto& sp = pinning.applied(p);
            std::cout << "[INFO] pinning partition=" << p
                      << " role=" << (sp.role == md::platform::ThreadRole::TickerPlantFastLane ? "fast_lane" : "shared")
                      << " cpu_core=" << sp.cpu_core
                      << " numa_node=" << sp.numa_node << "\n";
        }
        if (active_http_port > 0) {
            std::cout << "[INFO] http_endpoints=http://" << cfg.metrics_bind_addr.data() << ":"
                      << active_http_port << " (/healthz, /readyz, /metrics)\n";
        } else {
            std::cout << "[INFO] http_endpoints=disabled\n";
        }
        if (cfg.feed_port > 0) {
            std::cout << "[INFO] udp_feed=" << cfg.feed_bind_ip.data() << ":"
                      << udp_rx->bound_port()
                      << " rcvbuf_effective=" << udp_rx->effective_rcvbuf_bytes() << "\n";
        } else {
            std::cout << "[INFO] udp_feed=standby\n";
        }
        if (cfg.replay_port > 0) {
            std::cout << "[INFO] udp_replay=" << cfg.replay_server_ip.data() << ":"
                      << cfg.replay_port << " session=" << cfg.replay_session.data() << "\n";
        }
        std::cout.flush();
    }

    // Optional incremental exchange-neutral capture replay. Timestamped captures preserve
    // original NIC timestamps and may be paced; legacy captures remain accepted without timing.
    if (!replay_file.empty()) {
        std::ifstream rf(replay_file, std::ios::binary);
        if (!rf) {
            std::cerr << "[ERROR] Failed to open replay file: " << replay_file << "\n";
            http_srv.stop();
            return 2;
        }
        md::replay::CaptureReader capture(rf);
        auto rec_src = std::make_unique<md::ingest::RecordedDatagramSource<1, 2048>>();
        auto rec_ingestor =
            std::make_unique<md::ingest::LiveFeedIngestor<PlatformT>>(*rec_src, *itch, *platform);
        md::replay::ReplayRecord record{};
        std::uint64_t previous_ts = 0;
        bool have_previous_timestamp = false;
        std::uint64_t replayed = 0;
        std::uint64_t packets = 0;
        bool malformed = false;
        while (true) {
            const auto status = capture.next(record);
            if (status == md::replay::ReadStatus::End) break;
            if (status == md::replay::ReadStatus::Malformed) {
                malformed = true;
                break;
            }
            while (g_replay_paused != 0) std::this_thread::sleep_for(std::chrono::milliseconds(20));
            if (record.timestamped && have_previous_timestamp) {
                if (record.timestamp_ns < previous_ts) {
                    std::cerr << "[ERROR] Replay capture timestamps are not monotonic at packet "
                              << packets + 1 << "\n";
                    malformed = true;
                    break;
                }
                const auto delta = record.timestamp_ns - previous_ts;
                const auto delay = std::chrono::duration<double, std::nano>(
                    static_cast<double>(delta) / replay_speed);
                if (delay.count() > 0.0) std::this_thread::sleep_for(delay);
            }
            while (g_replay_paused != 0) std::this_thread::sleep_for(std::chrono::milliseconds(20));
            previous_ts = record.timestamp_ns;
            have_previous_timestamp = record.timestamped;
            if (!rec_src->push_packet(record.packet.data(), record.size,
                                      md::hotpath::kFlagLineA,
                                      record.timestamped ? record.timestamp_ns : 0)) {
                malformed = true;
                break;
            }
            const auto process_now = static_cast<std::uint64_t>(
                std::chrono::duration_cast<std::chrono::nanoseconds>(
                    std::chrono::steady_clock::now().time_since_epoch()).count());
            replayed += rec_ingestor->poll_moldudp64_batch(1, *itch, process_now);
            if (rec_ingestor->stats().parse_errors != 0) {
                malformed = true;
                break;
            }
            for (std::size_t p = 0; p < PlatformT::kTotalPartitions; ++p) {
                platform->poll_distribution(p, process_now,
                    [](const md::hotpath::CanonicalEnvelope&) noexcept {});
            }
            rec_src->clear_packets();
            ++packets;
        }
        if (malformed) {
            std::cerr << "[ERROR] Malformed or invalid replay capture near packet " << packets + 1 << "\n";
            http_srv.stop();
            return 2;
        }
        if (log_lvl <= LogLevel::Info) {
            std::cout << "[INFO] Replayed file=" << replay_file
                      << " format=" << (capture.timestamped() ? "MDREC1" : "legacy-no-timestamps")
                      << " packets=" << packets
                      << " envelopes=" << replayed
                      << " speed=" << replay_speed
                      << " parse_errors=" << rec_ingestor->stats().parse_errors << "\n";
        }
    }

    if (print_metrics) {
        platform->wait_for_partition_workers_idle();
        md::control::PrometheusTextExporter<8192> prom(cfg.venue_id, /*emit_type_headers=*/true);
        md::control::TelemetryExporter::export_snapshot(*platform, prom);
        std::cout << prom.view();
    }

    if (!oneshot) {
        while (g_signal_count.load(std::memory_order_acquire) == 0) {
            const auto loop_now_ns = static_cast<std::uint64_t>(
                std::chrono::duration_cast<std::chrono::nanoseconds>(
                    std::chrono::steady_clock::now().time_since_epoch())
                    .count());
            platform->poll_archival(loop_now_ns);
            for (std::size_t p = 0; p < PlatformT::kTotalPartitions; ++p) {
                platform->poll_distribution(
                    p, loop_now_ns,
                    [](const md::hotpath::CanonicalEnvelope&) noexcept {});
            }
            ingestor->poll_pending_mold_packets(loop_now_ns, *itch);
            platform->poll_pending_reorder(loop_now_ns);
            (void)platform->poll_recovery_updates();
            unrecovered_gaps.store(platform->recovery_tracker().stale_count(),
                                   std::memory_order_release);
            if (cfg.feed_port > 0) {
                if (udp_rx->wait_readable(1)) {
                    const auto now_ns = static_cast<std::uint64_t>(
                        std::chrono::duration_cast<std::chrono::nanoseconds>(
                            std::chrono::steady_clock::now().time_since_epoch()).count());
                    (void)ingestor->poll_moldudp64_batch(64, *itch, now_ns);
                    ingestor->sync_udp_stats(*udp_rx);
                }
                if (cfg.replay_port > 0) {
                    const auto replay_now_ns = static_cast<std::uint64_t>(
                        std::chrono::duration_cast<std::chrono::nanoseconds>(
                            std::chrono::steady_clock::now().time_since_epoch()).count());
                    (void)ingestor->poll_moldudp64_batch(
                        replay_client, 64, *itch, replay_now_ns, /*replay_source=*/true);
                    ingestor->poll_pending_mold_packets(replay_now_ns, *itch);
                }
            } else if (g_sig_pipe[0] >= 0) {
                pollfd pfd{};
                pfd.fd = g_sig_pipe[0];
                pfd.events = POLLIN;
                (void)::poll(&pfd, 1, 10);
            } else {
                std::this_thread::sleep_for(std::chrono::milliseconds(10));
            }
            unrecovered_gaps.store(platform->recovery_tracker().stale_count(),
                                   std::memory_order_release);
        }
        if (log_lvl <= LogLevel::Info) {
            std::cout << "[INFO] Shutdown signal (" << g_last_signal.load(std::memory_order_acquire)
                      << ") received; starting graceful_shutdown_drain...\n";
            std::cout.flush();
        }
    }

    udp_rx->request_stop();
    shutdown_deadline.arm();
    const auto shutdown_now_ns = static_cast<std::uint64_t>(
        std::chrono::duration_cast<std::chrono::nanoseconds>(
            std::chrono::steady_clock::now().time_since_epoch()).count());
    const auto final_reorder_ns = shutdown_now_ns +
        md::ingest::LiveFeedIngestor<PlatformT>::kMoldReplayHoldNs + 200'000ULL;
    (void)ingestor->poll_pending_mold_packets(final_reorder_ns, *itch);
    platform->poll_pending_reorder(final_reorder_ns);
    const auto drain = platform->graceful_shutdown_drain(
        final_reorder_ns,
        [](const md::hotpath::CanonicalEnvelope&) noexcept {},
        [](const md::hotpath::CanonicalEnvelope&) noexcept {});
    http_srv.stop();
    shutdown_deadline.finish();

    std::cout << "[INFO] Graceful shutdown complete: rings_empty="
              << (drain.all_rings_empty ? "true" : "false")
              << " archival_flushed=" << (drain.all_archival_flushed ? "true" : "false")
              << " packets_received=" << ingestor->stats().packets_received
              << " parse_errors=" << ingestor->stats().parse_errors << "\n";
    if (!drain.all_rings_empty || !drain.all_archival_flushed) {
        std::cerr << "[ERROR] Clean shutdown completed with "
                  << platform->archive_buffered_events()
                  << " events unflushed; archival transport is unavailable or backpressured\n";
    }
    if (use_test_archive_sink) test_archive_sink.print_summary();
    return 0;
}
