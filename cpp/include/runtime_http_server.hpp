#pragma once

#include "live_feed_ingest.hpp"
#include "metrics_exporter.hpp"

#include <arpa/inet.h>
#include <array>
#include <atomic>
#include <cerrno>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <fcntl.h>
#include <netinet/in.h>
#include <poll.h>
#include <string>
#include <sys/socket.h>
#include <sys/time.h>
#include <thread>
#include <unistd.h>

namespace md::runtime {

// Lightweight, dependency-free POSIX HTTP/1.1 server for /healthz, /readyz, and /metrics.
// Runs exclusively on a cold-path control thread; never touches hot-path writer threads.
class RuntimeHttpServer {
public:
    RuntimeHttpServer() noexcept {
        if (::pipe(wake_pipe_) == 0) {
            for (int fd : wake_pipe_) {
                const int fl = ::fcntl(fd, F_GETFL, 0);
                if (fl >= 0) (void)::fcntl(fd, F_SETFL, fl | O_NONBLOCK);
            }
        }
    }

    ~RuntimeHttpServer() {
        stop();
        for (int& fd : wake_pipe_) {
            if (fd >= 0) {
                ::close(fd);
                fd = -1;
            }
        }
    }

    RuntimeHttpServer(const RuntimeHttpServer&) = delete;
    RuntimeHttpServer& operator=(const RuntimeHttpServer&) = delete;

    template <typename PlatformT>
    [[nodiscard]] bool start(const char* bind_ip,
                             std::uint16_t port,
                             const PlatformT& platform,
                             const md::ingest::IngestStats* ingest_stats,
                             const std::atomic<bool>* feed_connected,
                             const std::atomic<std::uint64_t>* unrecovered_gaps,
                             std::uint32_t venue_id) noexcept {
        stop();
        // Drain any stale bytes from wake_pipe_ before launching the worker thread.
        if (wake_pipe_[0] >= 0) {
            std::array<char, 32> tmp{};
            while (::read(wake_pipe_[0], tmp.data(), tmp.size()) > 0) {}
        }
        listen_fd_ = ::socket(AF_INET, SOCK_STREAM, 0);
        if (listen_fd_ < 0) return false;

        int reuse = 1;
        (void)::setsockopt(listen_fd_, SOL_SOCKET, SO_REUSEADDR, &reuse, sizeof(reuse));

        const int fl = ::fcntl(listen_fd_, F_GETFL, 0);
        if (fl < 0 || ::fcntl(listen_fd_, F_SETFL, fl | O_NONBLOCK) < 0) {
            close_listen();
            return false;
        }

        sockaddr_in addr{};
        addr.sin_family = AF_INET;
        addr.sin_port = htons(port);
        if (bind_ip == nullptr || std::strcmp(bind_ip, "0.0.0.0") == 0) {
            addr.sin_addr.s_addr = htonl(INADDR_ANY);
        } else if (::inet_pton(AF_INET, bind_ip, &addr.sin_addr) != 1) {
            close_listen();
            return false;
        }

        if (::bind(listen_fd_, reinterpret_cast<const sockaddr*>(&addr), sizeof(addr)) < 0) {
            close_listen();
            return false;
        }
        if (::listen(listen_fd_, 16) < 0) {
            close_listen();
            return false;
        }

        sockaddr_in bound{};
        socklen_t blen = sizeof(bound);
        if (::getsockname(listen_fd_, reinterpret_cast<sockaddr*>(&bound), &blen) == 0) {
            bound_port_ = ntohs(bound.sin_port);
        }

        stop_requested_.store(false, std::memory_order_release);
        worker_ = std::thread([this, &platform, ingest_stats, feed_connected, unrecovered_gaps, venue_id]() {
            serve_loop(platform, ingest_stats, feed_connected, unrecovered_gaps, venue_id);
        });
        return true;
    }

    void stop() noexcept {
        stop_requested_.store(true, std::memory_order_release);
        if (wake_pipe_[1] >= 0) {
            const char c = 1;
            const ssize_t w = ::write(wake_pipe_[1], &c, 1);
            (void)w;
        }
        if (worker_.joinable()) {
            worker_.join();
        }
        close_listen();
    }

    [[nodiscard]] std::uint16_t bound_port() const noexcept { return bound_port_; }

    [[nodiscard]] static bool is_loopback_ip(const char* ip) noexcept {
        if (ip == nullptr) return false;
        return std::strcmp(ip, "127.0.0.1") == 0 || std::strcmp(ip, "::1") == 0 ||
               std::strcmp(ip, "localhost") == 0;
    }

private:
    void close_listen() noexcept {
        if (listen_fd_ >= 0) {
            ::close(listen_fd_);
            listen_fd_ = -1;
        }
    }

    static void write_all(int fd, const char* data, std::size_t len) noexcept {
        std::size_t off = 0;
        while (off < len) {
#if defined(MSG_NOSIGNAL)
            constexpr int kSendFlags = MSG_NOSIGNAL;
#else
            constexpr int kSendFlags = 0;
#endif
            const ssize_t n = ::send(fd, data + off, len - off, kSendFlags);
            if (n <= 0) break;
            off += static_cast<std::size_t>(n);
        }
    }

    static void send_response(int fd,
                              int status_code,
                              const char* status_text,
                              const char* content_type,
                              std::string_view body) noexcept {
        std::array<char, 512> hdr{};
        const int hlen = std::snprintf(
            hdr.data(),
            hdr.size(),
            "HTTP/1.1 %d %s\r\nContent-Type: %s\r\nContent-Length: %zu\r\nConnection: close\r\n\r\n",
            status_code,
            status_text,
            content_type,
            body.size());
        if (hlen > 0) {
            write_all(fd, hdr.data(), static_cast<std::size_t>(hlen));
        }
        if (!body.empty()) {
            write_all(fd, body.data(), body.size());
        }
    }

    template <typename PlatformT>
    void serve_loop(const PlatformT& platform,
                    const md::ingest::IngestStats* ingest_stats,
                    const std::atomic<bool>* feed_connected,
                    const std::atomic<std::uint64_t>* unrecovered_gaps,
                    std::uint32_t venue_id) noexcept {
        while (!stop_requested_.load(std::memory_order_acquire)) {
            pollfd pfds[2]{};
            pfds[0].fd = listen_fd_;
            pfds[0].events = POLLIN;
            nfds_t nfds = 1;
            if (wake_pipe_[0] >= 0) {
                pfds[1].fd = wake_pipe_[0];
                pfds[1].events = POLLIN;
                nfds = 2;
            }

            const int rc = ::poll(pfds, nfds, 250);
            if (rc <= 0) continue;
            if (nfds == 2 && (pfds[1].revents & POLLIN) != 0) {
                std::array<char, 32> tmp{};
                while (::read(wake_pipe_[0], tmp.data(), tmp.size()) > 0) {}
                break;
            }
            if ((pfds[0].revents & POLLIN) == 0) continue;

            for (;;) {
                const int client_fd = ::accept(listen_fd_, nullptr, nullptr);
                if (client_fd < 0) break;
                // On BSD/macOS, accepted sockets inherit O_NONBLOCK from listen_fd_; restore blocking mode.
                const int cfl = ::fcntl(client_fd, F_GETFL, 0);
                if (cfl >= 0 && (cfl & O_NONBLOCK) != 0) {
                    (void)::fcntl(client_fd, F_SETFL, cfl & ~O_NONBLOCK);
                }
#if defined(SO_NOSIGPIPE)
                int no_sigpipe = 1;
                (void)::setsockopt(client_fd, SOL_SOCKET, SO_NOSIGPIPE, &no_sigpipe, sizeof(no_sigpipe));
#endif
                // Bound a slow or idle client so the serial control loop remains responsive.
                constexpr timeval kClientTimeout{0, 100'000};
                (void)::setsockopt(
                    client_fd, SOL_SOCKET, SO_RCVTIMEO, &kClientTimeout, sizeof(kClientTimeout));
                (void)::setsockopt(
                    client_fd, SOL_SOCKET, SO_SNDTIMEO, &kClientTimeout, sizeof(kClientTimeout));
                handle_client(
                    client_fd, platform, ingest_stats, feed_connected, unrecovered_gaps, venue_id);
                ::close(client_fd);
            }
        }
    }

    template <typename PlatformT>
    void handle_client(int client_fd,
                       const PlatformT& platform,
                       const md::ingest::IngestStats* ingest_stats,
                       const std::atomic<bool>* feed_connected,
                       const std::atomic<std::uint64_t>* unrecovered_gaps,
                       std::uint32_t venue_id) noexcept {
        std::array<char, 2048> req{};
        const ssize_t n = ::recv(client_fd, req.data(), req.size() - 1, 0);
        if (n <= 0) return;
        req[static_cast<std::size_t>(n)] = '\0';
        std::string_view req_sv(req.data(), static_cast<std::size_t>(n));

        const auto sp1 = req_sv.find(' ');
        if (sp1 == std::string_view::npos) {
            send_response(client_fd, 400, "Bad Request", "application/json", "{\"error\":\"bad_request\"}\n");
            return;
        }
        if (req_sv.substr(0, sp1) != "GET") {
            send_response(client_fd, 405, "Method Not Allowed", "application/json",
                          "{\"error\":\"method_not_allowed\"}\n");
            return;
        }
        const auto rest = req_sv.substr(sp1 + 1);
        const auto sp2 = rest.find(' ');
        std::string_view path = (sp2 == std::string_view::npos) ? rest : rest.substr(0, sp2);
        if (const auto query = path.find('?'); query != std::string_view::npos) {
            path = path.substr(0, query);
        }

        if (path == "/healthz") {
            const auto health = platform.health_status();
            std::array<char, 1024> body{};
            const auto res = md::control::format_health_json(health, false, body);
            send_response(client_fd,
                          res.http_status,
                          res.http_status == 200 ? "OK" : "Service Unavailable",
                          "application/json",
                          std::string_view(body.data(), res.body_len));
            return;
        }

        if (path == "/readyz") {
            auto health = platform.health_status();
            const bool conn = (feed_connected == nullptr) ? true : feed_connected->load(std::memory_order_acquire);
            if (!conn) {
                health.ready = false;
            }
            std::array<char, 1024> body{};
            const auto res = md::control::format_health_json(health, true, body);
            send_response(client_fd,
                          res.http_status,
                          res.http_status == 200 ? "OK" : "Service Unavailable",
                          "application/json",
                          std::string_view(body.data(), res.body_len));
            return;
        }

        if (path == "/metrics") {
            md::control::PrometheusTextExporter<16384> prom(venue_id, /*emit_type_headers=*/true);
            md::control::TelemetryExporter::export_snapshot(platform, prom);
            if (ingest_stats != nullptr) {
                prom.write_counter("ingest_packets_received_total", ingest_stats->packets_received);
                prom.write_counter("ingest_bytes_received_total", ingest_stats->bytes_received);
                prom.write_counter("ingest_envelopes_forwarded_total", ingest_stats->envelopes_forwarded);
                prom.write_counter("ingest_parse_errors_total", ingest_stats->parse_errors);
                prom.write_counter("ingest_os_drops_total", ingest_stats->packets_dropped_os);
                prom.write_counter("ingest_heartbeats_total", ingest_stats->heartbeats_received);
                prom.write_counter("ingest_heartbeat_tail_gaps_total", ingest_stats->heartbeat_tail_gaps);
                prom.write_counter("ingest_source_filtered_total", ingest_stats->packets_filtered_source);
                prom.write_counter("ingest_end_of_session_total", ingest_stats->end_of_session_received);
                prom.write_counter("order_table_overflows_total", ingest_stats->order_table_overflows);
            }
            const bool conn = (feed_connected == nullptr) ? true : feed_connected->load(std::memory_order_acquire);
            const std::uint64_t gaps =
                (unrecovered_gaps == nullptr) ? 0 : unrecovered_gaps->load(std::memory_order_acquire);
            prom.write_gauge("feed_connected", conn ? 1.0 : 0.0);
            prom.write_gauge("unrecovered_gaps", static_cast<double>(gaps));
            if (prom.truncated()) {
                send_response(client_fd, 503, "Service Unavailable", "application/json",
                              "{\"error\":\"metrics_truncated\"}\n");
                return;
            }
            send_response(client_fd,
                          200,
                          "OK",
                          "text/plain; version=0.0.4; charset=utf-8",
                          prom.view());
            return;
        }

        send_response(client_fd, 404, "Not Found", "application/json", "{\"error\":\"not_found\"}\n");
    }

    int listen_fd_{-1};
    int wake_pipe_[2]{-1, -1};
    std::uint16_t bound_port_{0};
    std::atomic<bool> stop_requested_{false};
    std::thread worker_;
};

}  // namespace md::runtime
