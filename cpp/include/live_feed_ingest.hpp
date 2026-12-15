#pragma once

#include "marketdata_pipeline.hpp"
#include "venue_adapter.hpp"

#include <arpa/inet.h>
#include <array>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <fcntl.h>
#include <netinet/in.h>
#include <poll.h>
#include <sys/socket.h>
#include <time.h>
#include <sys/time.h>
#include <unistd.h>

namespace md::ingest {

struct DatagramPacket {
    const std::byte* data{nullptr};
    std::size_t size{0};
    std::uint8_t line_flag{md::hotpath::kFlagLineA};
    std::uint64_t nic_ingest_ts_ns{0};
};

struct IngestStats {
    std::atomic<std::uint64_t> datagrams_received{0};
    std::atomic<std::uint64_t> packets_received{0};
    std::atomic<std::uint64_t> bytes_received{0};
    std::atomic<std::uint64_t> envelopes_forwarded{0};
    std::atomic<std::uint64_t> empty_polls{0};
    std::atomic<std::uint64_t> packets_dropped_sim{0};
    std::atomic<std::uint64_t> packets_dropped_os{0};
    std::atomic<std::uint64_t> parse_errors{0};
    std::atomic<std::uint64_t> heartbeats_received{0};
    std::atomic<std::uint64_t> heartbeat_tail_gaps{0};
    std::atomic<std::uint64_t> packets_filtered_source{0};
    std::atomic<std::uint64_t> end_of_session_received{0};
    std::atomic<std::uint64_t> recv_errors{0};
    std::atomic<std::uint64_t> order_table_overflows{0};
};

// Cold/capture-boundary interface separating raw network/file I/O from the frozen hot path.
class IDatagramSource {
public:
    virtual ~IDatagramSource() = default;

    // Non-blocking poll into caller-provided `buf[0..buf_cap)`.
    // Returns true if a datagram was populated into `out_pkt`.
    [[nodiscard]] virtual bool poll_datagram(std::byte* buf,
                                             std::size_t buf_cap,
                                             DatagramPacket& out_pkt) noexcept = 0;
};

// Real POSIX non-blocking UDP / multicast datagram receiver (zero allocation on poll).
// Supports configurable SO_RCVBUF, OS drop counting (SO_RXQ_OVFL on Linux),
// structured error reporting, and clean pipe-based wakeup for blocking poll loops.
class UdpDatagramSource final : public IDatagramSource {
public:
    explicit UdpDatagramSource(std::uint8_t line_flag = md::hotpath::kFlagLineA) noexcept
        : line_flag_(line_flag) {
        init_wakeup_pipe();
    }

    ~UdpDatagramSource() override {
        close_socket();
        close_wakeup_pipe();
    }

    UdpDatagramSource(const UdpDatagramSource&) = delete;
    UdpDatagramSource& operator=(const UdpDatagramSource&) = delete;

    [[nodiscard]] bool bind_udp(const char* bind_ip,
                                std::uint16_t port,
                                const char* multicast_group = nullptr,
                                int requested_rcvbuf_bytes = 0,
                                const char* allowed_source_ip = nullptr) noexcept {
        close_socket();
        clear_error();
        stop_requested_.store(false, std::memory_order_release);

        fd_ = ::socket(AF_INET, SOCK_DGRAM, 0);
        if (fd_ < 0) {
            record_errno("socket(AF_INET, SOCK_DGRAM) failed");
            return false;
        }

#if defined(SO_TIMESTAMPNS)
        int timestamp_enabled = 1;
        if (::setsockopt(fd_, SOL_SOCKET, SO_TIMESTAMPNS, &timestamp_enabled,
                         sizeof(timestamp_enabled)) < 0) {
            std::fprintf(stderr,
                         "[WARN] UdpDatagramSource: SO_TIMESTAMPNS unavailable: %s\n",
                         std::strerror(errno));
        }
#elif defined(SO_TIMESTAMP)
        int timestamp_enabled = 1;
        if (::setsockopt(fd_, SOL_SOCKET, SO_TIMESTAMP, &timestamp_enabled,
                         sizeof(timestamp_enabled)) < 0) {
            std::fprintf(stderr,
                         "[WARN] UdpDatagramSource: SO_TIMESTAMP unavailable: %s\n",
                         std::strerror(errno));
        }
#endif

        if (multicast_group != nullptr && multicast_group[0] != '\0') {
            int reuse = 1;
            if (::setsockopt(fd_, SOL_SOCKET, SO_REUSEADDR, &reuse, sizeof(reuse)) < 0) {
                record_errno("setsockopt(SO_REUSEADDR) failed");
                close_socket();
                return false;
            }
        }

        if (requested_rcvbuf_bytes > 0) {
            if (::setsockopt(fd_,
                             SOL_SOCKET,
                             SO_RCVBUF,
                             &requested_rcvbuf_bytes,
                             sizeof(requested_rcvbuf_bytes)) < 0) {
                record_errno("setsockopt(SO_RCVBUF) failed");
                close_socket();
                return false;
            }
        }

        int actual_rcvbuf = 0;
        socklen_t rcvbuf_len = sizeof(actual_rcvbuf);
        if (::getsockopt(fd_, SOL_SOCKET, SO_RCVBUF, &actual_rcvbuf, &rcvbuf_len) == 0) {
            effective_rcvbuf_bytes_ = actual_rcvbuf;
            if (requested_rcvbuf_bytes > 0 && actual_rcvbuf < requested_rcvbuf_bytes) {
                std::fprintf(stderr,
                             "[WARN] UdpDatagramSource: requested SO_RCVBUF=%d, effective=%d\n",
                             requested_rcvbuf_bytes,
                             actual_rcvbuf);
            }
        }

#ifdef SO_RXQ_OVFL
        int ovfl = 1;
        if (::setsockopt(fd_, SOL_SOCKET, SO_RXQ_OVFL, &ovfl, sizeof(ovfl)) < 0) {
            std::fprintf(stderr,
                         "[WARN] UdpDatagramSource: setsockopt(SO_RXQ_OVFL) failed: %s\n",
                         std::strerror(errno));
        }
#endif

        const int flags = ::fcntl(fd_, F_GETFL, 0);
        if (flags < 0 || ::fcntl(fd_, F_SETFL, flags | O_NONBLOCK) < 0) {
            record_errno("fcntl(O_NONBLOCK) failed");
            close_socket();
            return false;
        }

        sockaddr_in addr{};
        addr.sin_family = AF_INET;
        addr.sin_port = htons(port);
        if (bind_ip == nullptr || std::strcmp(bind_ip, "0.0.0.0") == 0) {
            addr.sin_addr.s_addr = htonl(INADDR_ANY);
        } else if (::inet_pton(AF_INET, bind_ip, &addr.sin_addr) != 1) {
            record_error(EINVAL, "inet_pton(bind_ip) failed: invalid IPv4 address");
            close_socket();
            return false;
        }

        if (::bind(fd_, reinterpret_cast<const sockaddr*>(&addr), sizeof(addr)) < 0) {
            record_errno("bind() failed");
            close_socket();
            return false;
        }

        if (multicast_group != nullptr && multicast_group[0] != '\0') {
            ip_mreq mreq{};
            if (::inet_pton(AF_INET, multicast_group, &mreq.imr_multiaddr) != 1) {
                record_error(EINVAL, "inet_pton(multicast_group) failed: invalid IPv4 address");
                close_socket();
                return false;
            }
            mreq.imr_interface.s_addr = addr.sin_addr.s_addr;
            if (::setsockopt(fd_, IPPROTO_IP, IP_ADD_MEMBERSHIP, &mreq, sizeof(mreq)) < 0) {
                record_errno("setsockopt(IP_ADD_MEMBERSHIP) failed");
                close_socket();
                return false;
            }
        }
        allowed_source_enabled_ = false;
        if (allowed_source_ip != nullptr && allowed_source_ip[0] != '\0') {
            if (::inet_pton(AF_INET, allowed_source_ip, &allowed_source_addr_) != 1) {
                record_error(EINVAL, "inet_pton(allowed_source_ip) failed: invalid IPv4 address");
                close_socket();
                return false;
            }
            allowed_source_enabled_ = true;
        }
        return true;
    }

    [[nodiscard]] std::uint16_t bound_port() const noexcept {
        if (fd_ < 0) return 0;
        sockaddr_in addr{};
        socklen_t len = sizeof(addr);
        if (::getsockname(fd_, reinterpret_cast<sockaddr*>(&addr), &len) < 0) return 0;
        return ntohs(addr.sin_port);
    }

    [[nodiscard]] int effective_rcvbuf_bytes() const noexcept { return effective_rcvbuf_bytes_; }
    [[nodiscard]] int last_error_code() const noexcept { return last_error_code_; }
    [[nodiscard]] const char* last_error_message() const noexcept {
        return last_error_msg_.data();
    }
    [[nodiscard]] std::uint64_t os_packets_dropped() const noexcept { return os_packets_dropped_; }
    [[nodiscard]] std::uint64_t recv_error_count() const noexcept { return recv_error_count_; }
    [[nodiscard]] std::uint64_t filtered_source_count() const noexcept {
        return filtered_source_count_;
    }

    [[nodiscard]] static constexpr bool os_drop_counter_supported() noexcept {
#ifdef SO_RXQ_OVFL
        return true;
#else
        return false;
#endif
    }

    // Signals any thread blocked in wait_readable() to wake up and exit cleanly.
    void request_stop() noexcept {
        stop_requested_.store(true, std::memory_order_release);
        if (wake_pipe_[1] >= 0) {
            const char byte = 1;
            const ssize_t wr = ::write(wake_pipe_[1], &byte, 1);
            (void)wr;
        }
    }

    [[nodiscard]] bool stop_requested() const noexcept {
        return stop_requested_.load(std::memory_order_acquire);
    }

    // Waits without busy-waiting until the UDP socket is readable, timeout expires, or stop is requested.
    // Returns true if socket is readable, false on timeout/stop/error.
    [[nodiscard]] bool wait_readable(int timeout_ms) noexcept {
        if (fd_ < 0 || stop_requested()) return false;
        pollfd pfds[2]{};
        pfds[0].fd = fd_;
        pfds[0].events = POLLIN;
        nfds_t nfds = 1;
        if (wake_pipe_[0] >= 0) {
            pfds[1].fd = wake_pipe_[0];
            pfds[1].events = POLLIN;
            nfds = 2;
        }
        const int rc = ::poll(pfds, nfds, timeout_ms);
        if (rc < 0) {
            if (errno != EINTR) {
                record_errno("poll() failed");
            }
            return false;
        }
        if (rc == 0) return false;
        if (nfds == 2 && (pfds[1].revents & POLLIN) != 0) {
            drain_wakeup_pipe();
            return false;
        }
        return (pfds[0].revents & POLLIN) != 0 && !stop_requested();
    }

    [[nodiscard]] bool poll_datagram(std::byte* buf,
                                     std::size_t buf_cap,
                                     DatagramPacket& out_pkt) noexcept override {
        if (fd_ < 0 || buf == nullptr || buf_cap == 0) return false;

        iovec iov{};
        iov.iov_base = buf;
        iov.iov_len = buf_cap;

        alignas(cmsghdr) std::array<std::byte, 64> cbuf{};
        msghdr msg{};
        sockaddr_in sender{};
        msg.msg_name = &sender;
        msg.msg_namelen = sizeof(sender);
        msg.msg_iov = &iov;
        msg.msg_iovlen = 1;
        msg.msg_control = cbuf.data();
        msg.msg_controllen = cbuf.size();

        const ssize_t n = ::recvmsg(fd_, &msg, 0);
        if (n < 0) {
            if (errno != EAGAIN && errno != EWOULDBLOCK && errno != EINTR) {
                ++recv_error_count_;
                record_errno("recvmsg() failed");
            }
            return false;
        }
        if (n == 0) return false;
        if (allowed_source_enabled_ && sender.sin_addr.s_addr != allowed_source_addr_.s_addr) {
            ++filtered_source_count_;
            return false;
        }

#ifdef SO_RXQ_OVFL
        for (cmsghdr* cmsg = CMSG_FIRSTHDR(&msg); cmsg != nullptr;
             cmsg = CMSG_NXTHDR(&msg, cmsg)) {
            if (cmsg->cmsg_level == SOL_SOCKET && cmsg->cmsg_type == SO_RXQ_OVFL &&
                cmsg->cmsg_len >= CMSG_LEN(sizeof(std::uint32_t))) {
                std::uint32_t total_ovfl = 0;
                std::memcpy(&total_ovfl, CMSG_DATA(cmsg), sizeof(total_ovfl));
                if (total_ovfl >= last_os_ovfl_) {
                    os_packets_dropped_ += (total_ovfl - last_os_ovfl_);
                }
                last_os_ovfl_ = total_ovfl;
            }
        }
#endif

        std::uint64_t ingest_ts_ns = 0;
        for (cmsghdr* cmsg = CMSG_FIRSTHDR(&msg); cmsg != nullptr;
             cmsg = CMSG_NXTHDR(&msg, cmsg)) {
#if defined(SO_TIMESTAMPNS)
            if (cmsg->cmsg_level == SOL_SOCKET && cmsg->cmsg_type == SO_TIMESTAMPNS &&
                cmsg->cmsg_len >= CMSG_LEN(sizeof(timespec))) {
                timespec timestamp{};
                std::memcpy(&timestamp, CMSG_DATA(cmsg), sizeof(timestamp));
                ingest_ts_ns = static_cast<std::uint64_t>(timestamp.tv_sec) * 1'000'000'000ULL +
                               static_cast<std::uint64_t>(timestamp.tv_nsec);
                break;
            }
#endif
#if defined(SO_TIMESTAMP)
            if (cmsg->cmsg_level == SOL_SOCKET && cmsg->cmsg_type == SO_TIMESTAMP &&
                cmsg->cmsg_len >= CMSG_LEN(sizeof(timeval))) {
                timeval timestamp{};
                std::memcpy(&timestamp, CMSG_DATA(cmsg), sizeof(timestamp));
                ingest_ts_ns = static_cast<std::uint64_t>(timestamp.tv_sec) * 1'000'000'000ULL +
                               static_cast<std::uint64_t>(timestamp.tv_usec) * 1'000ULL;
                break;
            }
#endif
        }
        if (ingest_ts_ns == 0) {
            timespec realtime{};
            if (::clock_gettime(CLOCK_REALTIME, &realtime) == 0) {
                ingest_ts_ns = static_cast<std::uint64_t>(realtime.tv_sec) * 1'000'000'000ULL +
                               static_cast<std::uint64_t>(realtime.tv_nsec);
            }
        }
        out_pkt = DatagramPacket{
            .data = buf,
            .size = static_cast<std::size_t>(n),
            .line_flag = line_flag_,
            .nic_ingest_ts_ns = ingest_ts_ns,
        };
        return true;
    }

    void close_socket() noexcept {
        if (fd_ >= 0) {
            ::close(fd_);
            fd_ = -1;
        }
    }

private:
    void init_wakeup_pipe() noexcept {
        if (::pipe(wake_pipe_) == 0) {
            for (int fd : wake_pipe_) {
                const int fl = ::fcntl(fd, F_GETFL, 0);
                if (fl >= 0) (void)::fcntl(fd, F_SETFL, fl | O_NONBLOCK);
            }
        } else {
            wake_pipe_[0] = -1;
            wake_pipe_[1] = -1;
        }
    }

    void close_wakeup_pipe() noexcept {
        for (int& fd : wake_pipe_) {
            if (fd >= 0) {
                ::close(fd);
                fd = -1;
            }
        }
    }

    void drain_wakeup_pipe() noexcept {
        if (wake_pipe_[0] < 0) return;
        std::array<char, 64> tmp{};
        while (::read(wake_pipe_[0], tmp.data(), tmp.size()) > 0) {}
    }

    void clear_error() noexcept {
        last_error_code_ = 0;
        last_error_msg_.fill('\0');
    }

    void record_errno(const char* ctx) noexcept {
        const int err = errno;
        record_error(err, ctx);
    }

    void record_error(int err, const char* ctx) noexcept {
        last_error_code_ = err;
        std::snprintf(last_error_msg_.data(),
                      last_error_msg_.size(),
                      "%s: %s (errno=%d)",
                      ctx,
                      std::strerror(err),
                      err);
        std::fprintf(stderr, "[ERROR] UdpDatagramSource: %s\n", last_error_msg_.data());
    }

    int fd_{-1};
    int wake_pipe_[2]{-1, -1};
    std::atomic<bool> stop_requested_{false};
    std::uint8_t line_flag_;
    int effective_rcvbuf_bytes_{0};
    int last_error_code_{0};
    std::array<char, 256> last_error_msg_{};
    std::uint64_t os_packets_dropped_{0};
#ifdef SO_RXQ_OVFL
    std::uint32_t last_os_ovfl_{0};
#endif
    std::uint64_t recv_error_count_{0};
    std::uint64_t filtered_source_count_{0};
    in_addr allowed_source_addr_{};
    bool allowed_source_enabled_{false};
};

// Configurable deterministic packet-loss, burst-loss, reorder, and duplication profile.
struct LossSimulationConfig {
    double random_loss_prob{0.0};       // [0.0, 1.0]
    std::uint64_t seed{0x9E3779B97F4A7C15ULL};
    std::size_t burst_length{0};        // 0 disables burst loss
    std::size_t burst_gap{0};           // drop `burst_length` every `burst_gap` packets
    double reorder_prob{0.0};           // [0.0, 1.0] swap with next packet
    double duplicate_prob{0.0};         // [0.0, 1.0] emit packet twice
};

// Deterministic splitmix64 PRNG (zero allocation, fast).
class DeterministicRng {
public:
    explicit DeterministicRng(std::uint64_t seed) noexcept : state_(seed) {}

    [[nodiscard]] std::uint64_t next_u64() noexcept {
        std::uint64_t z = (state_ += 0x9E3779B97F4A7C15ULL);
        z = (z ^ (z >> 30)) * 0xBF58476D1CE4E5B9ULL;
        z = (z ^ (z >> 27)) * 0x94D049BB133111EBULL;
        return z ^ (z >> 31);
    }

    // Returns uniform double in [0.0, 1.0).
    [[nodiscard]] double next_unit() noexcept {
        return static_cast<double>(next_u64() >> 11) * (1.0 / 9007199254740992.0);
    }

private:
    std::uint64_t state_;
};

// High-fidelity recorded datagram source with deterministic packet-loss, burst-loss,
// reordering, and duplication injection.
template <std::size_t MaxPackets, std::size_t MaxPacketBytes>
class RecordedDatagramSource final : public IDatagramSource {
public:
    bool push_packet(const std::byte* data,
                     std::size_t size,
                     std::uint8_t line_flag,
                     std::uint64_t nic_ts_ns) noexcept {
        if (count_ >= MaxPackets || size > MaxPacketBytes || data == nullptr) return false;
        auto& slot = packets_[count_++];
        std::memcpy(slot.bytes.data(), data, size);
        slot.size = size;
        slot.line_flag = line_flag;
        slot.nic_ts_ns = nic_ts_ns;
        return true;
    }

    // Configures 1-based packet index to drop (0 disables).
    void set_drop_index(std::size_t one_based_idx) noexcept { drop_index_ = one_based_idx; }

    void set_loss_config(const LossSimulationConfig& cfg) noexcept {
        loss_cfg_ = cfg;
        rng_ = DeterministicRng(cfg.seed);
    }

    void reset_cursor() noexcept {
        cursor_ = 0;
        dropped_count_ = 0;
        duplicated_count_ = 0;
        reordered_count_ = 0;
        has_pending_dup_ = false;
        has_deferred_pkt_ = false;
        rng_ = DeterministicRng(loss_cfg_.seed);
    }

    void clear_packets() noexcept {
        count_ = 0;
        reset_cursor();
    }

    [[nodiscard]] bool poll_datagram(std::byte* buf,
                                     std::size_t buf_cap,
                                     DatagramPacket& out_pkt) noexcept override {
        if (has_pending_dup_) {
            has_pending_dup_ = false;
            return emit_slot(pending_dup_, buf, buf_cap, out_pkt);
        }

        while (cursor_ < count_) {
            const std::size_t one_based = cursor_ + 1;
            const auto& pkt = packets_[cursor_++];
            if (should_drop(one_based)) {
                ++dropped_count_;
                continue;
            }
            if (loss_cfg_.reorder_prob > 0.0 && !has_deferred_pkt_ && cursor_ < count_ &&
                rng_.next_unit() < loss_cfg_.reorder_prob) {
                deferred_pkt_ = pkt;
                has_deferred_pkt_ = true;
                ++reordered_count_;
                continue;
            }
            if (loss_cfg_.duplicate_prob > 0.0 && rng_.next_unit() < loss_cfg_.duplicate_prob) {
                pending_dup_ = pkt;
                has_pending_dup_ = true;
                ++duplicated_count_;
            }
            return emit_slot(pkt, buf, buf_cap, out_pkt);
        }

        if (has_deferred_pkt_) {
            has_deferred_pkt_ = false;
            return emit_slot(deferred_pkt_, buf, buf_cap, out_pkt);
        }
        return false;
    }

    [[nodiscard]] std::uint64_t dropped_count() const noexcept { return dropped_count_; }
    [[nodiscard]] std::uint64_t duplicated_count() const noexcept { return duplicated_count_; }
    [[nodiscard]] std::uint64_t reordered_count() const noexcept { return reordered_count_; }
    [[nodiscard]] std::size_t size() const noexcept { return count_; }

private:
    struct Slot {
        std::array<std::byte, MaxPacketBytes> bytes{};
        std::size_t size{0};
        std::uint8_t line_flag{md::hotpath::kFlagLineA};
        std::uint64_t nic_ts_ns{0};
    };

    [[nodiscard]] bool should_drop(std::size_t one_based_idx) noexcept {
        if (drop_index_ != 0 && one_based_idx == drop_index_) return true;
        if (loss_cfg_.burst_length > 0 && loss_cfg_.burst_gap > 0) {
            const std::size_t cycle = loss_cfg_.burst_gap + loss_cfg_.burst_length;
            const std::size_t pos = (one_based_idx - 1) % cycle;
            if (pos >= loss_cfg_.burst_gap) return true;
        }
        if (loss_cfg_.random_loss_prob > 0.0 && rng_.next_unit() < loss_cfg_.random_loss_prob) {
            return true;
        }
        return false;
    }

    [[nodiscard]] bool emit_slot(const Slot& pkt,
                                 std::byte* buf,
                                 std::size_t buf_cap,
                                 DatagramPacket& out_pkt) const noexcept {
        if (pkt.size > buf_cap || buf == nullptr) return false;
        std::memcpy(buf, pkt.bytes.data(), pkt.size);
        out_pkt = DatagramPacket{
            .data = buf,
            .size = pkt.size,
            .line_flag = pkt.line_flag,
            .nic_ingest_ts_ns = pkt.nic_ts_ns,
        };
        return true;
    }

    std::array<Slot, MaxPackets> packets_{};
    std::size_t count_{0};
    std::size_t cursor_{0};
    std::size_t drop_index_{0};
    LossSimulationConfig loss_cfg_{};
    DeterministicRng rng_{0x9E3779B97F4A7C15ULL};
    Slot pending_dup_{};
    bool has_pending_dup_{false};
    Slot deferred_pkt_{};
    bool has_deferred_pkt_{false};
    std::uint64_t dropped_count_{0};
    std::uint64_t duplicated_count_{0};
    std::uint64_t reordered_count_{0};
};

// Parsed MoldUDP64 20-byte header.
struct MoldUdp64Header {
    std::array<char, 10> session{};
    std::uint64_t sequence{0};
    std::uint16_t message_count{0};

    [[nodiscard]] bool is_heartbeat() const noexcept { return message_count == 0; }
    [[nodiscard]] bool is_end_of_session() const noexcept { return message_count == 0xFFFFU; }
};

[[nodiscard]] inline bool parse_moldudp64_header(const std::byte* data,
                                                 std::size_t len,
                                                 MoldUdp64Header& out) noexcept {
    if (data == nullptr || len < 20) return false;
    std::memcpy(out.session.data(), data, 10);
    out.sequence = md::adapters::read_be64(data + 10);
    out.message_count = md::adapters::read_be16(data + 18);
    return true;
}

// UDP MoldUDP64 retransmission client implementing md::recovery::IReplayClient.
// Sends a standard 20-byte MoldUDP64 request packet (10-byte session + 8-byte BE seq + 2-byte BE count).
class UdpMoldReplayClient final : public md::recovery::IReplayClient,
                                  public IDatagramSource {
public:
    UdpMoldReplayClient() noexcept = default;
    ~UdpMoldReplayClient() override { close_socket(); }

    UdpMoldReplayClient(const UdpMoldReplayClient&) = delete;
    UdpMoldReplayClient& operator=(const UdpMoldReplayClient&) = delete;

    [[nodiscard]] bool connect_udp(const char* server_ip,
                                   std::uint16_t server_port,
                                   const char* session_name = "NASDAQTEST") noexcept {
        close_socket();
        fd_ = ::socket(AF_INET, SOCK_DGRAM, 0);
        if (fd_ < 0) return false;
        const int fl = ::fcntl(fd_, F_GETFL, 0);
        if (fl < 0 || ::fcntl(fd_, F_SETFL, fl | O_NONBLOCK) < 0) {
            close_socket();
            return false;
        }
        server_addr_ = {};
        server_addr_.sin_family = AF_INET;
        server_addr_.sin_port = htons(server_port);
        if (server_ip == nullptr || ::inet_pton(AF_INET, server_ip, &server_addr_.sin_addr) != 1) {
            close_socket();
            return false;
        }
        session_.fill(' ');
        if (session_name != nullptr) {
            const std::size_t n = std::min<std::size_t>(std::strlen(session_name), 10);
            std::memcpy(session_.data(), session_name, n);
        }
        connected_ = true;
        return true;
    }

    bool request_replay(const md::recovery::ReplayRequest& req) noexcept override {
        ++requests_sent_;
        if (!connected_ || fd_ < 0 || req.to_seq < req.from_seq) {
            ++send_failures_;
            return false;
        }
        const std::uint64_t span = (req.to_seq - req.from_seq) + 1;
        const std::uint16_t count =
            (span > 0xFFFEULL) ? static_cast<std::uint16_t>(0xFFFEU) : static_cast<std::uint16_t>(span);

        std::array<std::byte, 20> pkt{};
        std::memcpy(pkt.data(), session_.data(), 10);
        for (std::size_t i = 0; i < 8; ++i) {
            pkt[10 + i] = static_cast<std::byte>((req.from_seq >> ((7 - i) * 8)) & 0xFF);
        }
        pkt[18] = static_cast<std::byte>((count >> 8) & 0xFF);
        pkt[19] = static_cast<std::byte>(count & 0xFF);

        const ssize_t sent = ::sendto(fd_,
                                      pkt.data(),
                                      pkt.size(),
                                      0,
                                      reinterpret_cast<const sockaddr*>(&server_addr_),
                                      sizeof(server_addr_));
        if (sent == static_cast<ssize_t>(pkt.size())) {
            last_request_ = req;
            return true;
        }
        ++send_failures_;
        return false;
    }

    [[nodiscard]] bool poll_datagram(std::byte* buf,
                                     std::size_t buf_cap,
                                     DatagramPacket& out_pkt) noexcept override {
        if (fd_ < 0 || buf == nullptr || buf_cap == 0) return false;
        sockaddr_in source{};
        socklen_t source_len = sizeof(source);
        const ssize_t received = ::recvfrom(fd_, buf, buf_cap, 0,
                                            reinterpret_cast<sockaddr*>(&source), &source_len);
        if (received < 0) {
            if (errno != EAGAIN && errno != EWOULDBLOCK && errno != EINTR) {
                ++receive_errors_;
            }
            return false;
        }
        if (source.sin_addr.s_addr != server_addr_.sin_addr.s_addr) {
            ++unexpected_sources_;
            return false;
        }
        out_pkt = DatagramPacket{
            .data = buf,
            .size = static_cast<std::size_t>(received),
            .line_flag = md::hotpath::kFlagLineA,
            .nic_ingest_ts_ns = static_cast<std::uint64_t>(
                std::chrono::duration_cast<std::chrono::nanoseconds>(
                    std::chrono::steady_clock::now().time_since_epoch()).count()),
        };
        ++responses_received_;
        return true;
    }

    [[nodiscard]] int socket_fd() const noexcept { return fd_; }
    [[nodiscard]] std::uint64_t requests_sent() const noexcept { return requests_sent_; }
    [[nodiscard]] std::uint64_t send_failures() const noexcept { return send_failures_; }
    [[nodiscard]] std::uint64_t responses_received() const noexcept { return responses_received_; }
    [[nodiscard]] std::uint64_t receive_errors() const noexcept { return receive_errors_; }
    [[nodiscard]] std::uint64_t unexpected_sources() const noexcept { return unexpected_sources_; }
    [[nodiscard]] const md::recovery::ReplayRequest& last_request() const noexcept {
        return last_request_;
    }

    void close_socket() noexcept {
        if (fd_ >= 0) {
            ::close(fd_);
            fd_ = -1;
        }
        connected_ = false;
    }

private:
    int fd_{-1};
    sockaddr_in server_addr_{};
    std::array<char, 10> session_{};
    bool connected_{false};
    std::uint64_t requests_sent_{0};
    std::uint64_t send_failures_{0};
    std::uint64_t responses_received_{0};
    std::uint64_t receive_errors_{0};
    std::uint64_t unexpected_sources_{0};
    md::recovery::ReplayRequest last_request_{};
};

// Clean integration bridge: IDatagramSource -> FeedSessionDriver -> MarketDataPlatform.
// Uses fixed-size rx_buf_ (zero dynamic allocation) and never modifies frozen hot-path types.
template <typename PlatformT, std::size_t MaxDatagramBytes = 2048>
class LiveFeedIngestor {
public:
    LiveFeedIngestor(IDatagramSource& source,
                     md::adapters::IVenueProtocolAdapter& adapter,
                     PlatformT& platform) noexcept
        : source_(source), driver_(adapter), platform_(platform) {}

    // Polls up to `max_datagrams` from the source and forwards decoded envelopes to the platform.
    std::size_t poll_batch(std::size_t max_datagrams, std::uint64_t now_ns) noexcept {
        std::size_t total_envelopes = 0;
        for (std::size_t i = 0; i < max_datagrams; ++i) {
            DatagramPacket pkt{};
            if (!source_.poll_datagram(rx_buf_.data(), rx_buf_.size(), pkt)) {
                ++stats_.empty_polls;
                break;
            }
            ++stats_.datagrams_received;
            ++stats_.packets_received;
            stats_.bytes_received += pkt.size;
            const std::size_t n = driver_.process_datagram(
                pkt.data,
                pkt.size,
                pkt.nic_ingest_ts_ns,
                [&](const md::hotpath::CanonicalEnvelope& env) noexcept {
                    platform_.on_feed_packet(env, pkt.line_flag, now_ns);
                });
            stats_.envelopes_forwarded += n;
            total_envelopes += n;
        }
        return total_envelopes;
    }

    // Polls up to `max_datagrams` of MoldUDP64-framed ITCH packets (20-byte header:
    // 10-byte session + 8-byte BE sequence + 2-byte BE msg_count) with strict validation,
    // heartbeat handling (msg_count == 0), and end-of-session handling (msg_count == 0xFFFF).
    template <typename MoldAdapterT>
    std::size_t poll_moldudp64_batch(std::size_t max_datagrams,
                                     MoldAdapterT& mold_adapter,
                                     std::uint64_t now_ns) noexcept {
        return poll_moldudp64_batch_from(source_, max_datagrams, mold_adapter, now_ns,
                                         /*replay_source=*/false);
    }

    template <typename MoldAdapterT>
    std::size_t poll_moldudp64_batch(IDatagramSource& source,
                                     std::size_t max_datagrams,
                                     MoldAdapterT& mold_adapter,
                                     std::uint64_t now_ns,
                                     bool replay_source = true) noexcept {
        return poll_moldudp64_batch_from(source, max_datagrams, mold_adapter, now_ns,
                                         replay_source);
    }

    template <typename MoldAdapterT>
    std::size_t poll_pending_mold_packets(std::uint64_t now_ns,
                                          MoldAdapterT& mold_adapter) noexcept {
        if (pending_mold_count_ == 0 || mold_gap_started_ns_ == 0 ||
            now_ns < mold_gap_started_ns_) return 0;
        const auto elapsed = now_ns - mold_gap_started_ns_;
        if (elapsed < kMoldReplayHoldNs) {
            if (now_ns >= mold_last_request_ns_ &&
                now_ns - mold_last_request_ns_ >= kMoldReplayRetryNs) {
                request_missing_mold_range(now_ns, /*retry=*/true);
            }
            return 0;
        }

        // The replay window expired. Advance to the first buffered packet; the platform's
        // sequence gate then emits a gap/stale marker while preserving subsequent ordering.
        const std::size_t oldest = find_oldest_pending_mold_packet();
        auto packet = pending_mold_[oldest];
        remove_pending_mold_packet(oldest);
        next_mold_sequence_ = packet.sequence;
        mold_gap_started_ns_ = 0;
        std::size_t count = process_mold_packet(packet.bytes.data(), packet.size,
                                                packet.sequence, packet.message_count,
                                                packet.line_flag, packet.ingest_ts_ns,
                                                now_ns, mold_adapter,
                                                packet.replay_source);
        next_mold_sequence_ += packet.message_count;
        count += drain_pending_mold_packets(now_ns, mold_adapter);
        return count;
    }

private:
    template <typename MoldAdapterT>
    std::size_t poll_moldudp64_batch_from(IDatagramSource& source,
                                          std::size_t max_datagrams,
                                          MoldAdapterT& mold_adapter,
                                          std::uint64_t now_ns,
                                          bool replay_source) noexcept {
        std::size_t total_envelopes = 0;
        for (std::size_t i = 0; i < max_datagrams; ++i) {
            DatagramPacket pkt{};
            if (!source.poll_datagram(rx_buf_.data(), rx_buf_.size(), pkt)) {
                ++stats_.empty_polls;
                break;
            }
            ++stats_.datagrams_received;
            ++stats_.packets_received;
            stats_.bytes_received += pkt.size;

            MoldUdp64Header hdr{};
            if (!parse_moldudp64_header(pkt.data, pkt.size, hdr)) {
                ++stats_.parse_errors;
                continue;
            }
            if (hdr.is_heartbeat()) {
                ++stats_.heartbeats_received;
                const auto expected_before = platform_.next_expected_feed_sequence();
                platform_.on_feed_heartbeat(hdr.sequence);
                if (hdr.sequence > expected_before) ++stats_.heartbeat_tail_gaps;
                continue;
            }
            if (hdr.is_end_of_session()) {
                ++stats_.end_of_session_received;
                end_of_session_ = true;
                continue;
            }
            if (!validate_mold_payload(pkt.data, pkt.size, hdr.message_count) ||
                hdr.sequence > UINT64_MAX - hdr.message_count) {
                ++stats_.parse_errors;
                continue;
            }

            if (!session_initialized_) {
                if (replay_source) {
                    ++stats_.parse_errors;
                    continue;
                }
                current_session_ = hdr.session;
                session_initialized_ = true;
                platform_.reset_feed_session(hdr.sequence);
                next_mold_sequence_ = hdr.sequence;
            } else if (hdr.session != current_session_) {
                if (replay_source) {
                    ++stats_.parse_errors;
                    continue;
                }
                current_session_ = hdr.session;
                pending_mold_count_ = 0;
                mold_gap_started_ns_ = 0;
                mold_last_request_ns_ = 0;
                next_mold_sequence_ = hdr.sequence;
                platform_.reset_feed_session(hdr.sequence);
            }
            if (hdr.session != current_session_) continue;
            if (hdr.sequence < next_mold_sequence_) continue;
            if (hdr.sequence > next_mold_sequence_) {
                if (!has_pending_mold_sequence(hdr.sequence)) {
                    if (pending_mold_count_ == kMoldReorderCapacity) {
                        poll_pending_mold_packets(now_ns + kMoldReplayHoldNs, mold_adapter);
                        if (hdr.sequence < next_mold_sequence_) continue;
                        if (hdr.sequence == next_mold_sequence_) {
                            total_envelopes += process_mold_packet(
                                pkt.data, pkt.size, hdr.sequence, hdr.message_count,
                                pkt.line_flag, pkt.nic_ingest_ts_ns, now_ns,
                                mold_adapter, replay_source);
                            next_mold_sequence_ += hdr.message_count;
                            total_envelopes += drain_pending_mold_packets(now_ns, mold_adapter);
                            continue;
                        }
                    }
                    if (pending_mold_count_ < kMoldReorderCapacity) {
                        auto& queued = pending_mold_[pending_mold_count_++];
                        queued.size = pkt.size;
                        queued.sequence = hdr.sequence;
                        queued.message_count = hdr.message_count;
                        queued.line_flag = pkt.line_flag;
                        queued.ingest_ts_ns = pkt.nic_ingest_ts_ns;
                        queued.queued_ns = now_ns;
                        queued.replay_source = replay_source;
                        std::memcpy(queued.bytes.data(), pkt.data, pkt.size);
                    }
                }
                if (mold_gap_started_ns_ == 0) mold_gap_started_ns_ = now_ns;
                request_missing_mold_range(now_ns);
                continue;
            }
            total_envelopes += process_mold_packet(
                pkt.data, pkt.size, hdr.sequence, hdr.message_count, pkt.line_flag,
                pkt.nic_ingest_ts_ns, now_ns, mold_adapter, replay_source);
            next_mold_sequence_ += hdr.message_count;
            total_envelopes += drain_pending_mold_packets(now_ns, mold_adapter);
        }
        if constexpr (requires { mold_adapter.order_table_overflows(); }) {
            stats_.order_table_overflows.store(
                mold_adapter.order_table_overflows(), std::memory_order_relaxed);
        }
        return total_envelopes;
    }

public:

    static constexpr std::uint64_t kMoldReplayHoldNs = 25'000'000ULL;
    static constexpr std::uint64_t kMoldReplayRetryNs = 5'000'000ULL;
    static constexpr std::size_t kMoldReorderCapacity = 512;

private:
    struct PendingMoldPacket {
        std::array<std::byte, MaxDatagramBytes> bytes{};
        std::size_t size{0};
        std::uint64_t sequence{0};
        std::uint16_t message_count{0};
        std::uint8_t line_flag{md::hotpath::kFlagLineA};
        std::uint64_t ingest_ts_ns{0};
        std::uint64_t queued_ns{0};
        bool replay_source{false};
    };

    [[nodiscard]] static bool validate_mold_payload(const std::byte* data,
                                                    std::size_t len,
                                                    std::uint16_t message_count) noexcept {
        if (data == nullptr || len < 20 || message_count == 0) return false;
        const std::byte* payload = data + 20;
        const std::size_t payload_len = len - 20;
        std::size_t offset = 0;
        for (std::uint16_t m = 0; m < message_count; ++m) {
            if (offset + 2 > payload_len) return false;
            const std::uint16_t msg_len = md::adapters::read_be16(payload + offset);
            if (msg_len == 0 || offset + 2 + msg_len > payload_len) return false;
            offset += 2 + msg_len;
        }
        return offset == payload_len;
    }

    [[nodiscard]] bool has_pending_mold_sequence(std::uint64_t sequence) const noexcept {
        for (std::size_t i = 0; i < pending_mold_count_; ++i) {
            if (pending_mold_[i].sequence == sequence) return true;
        }
        return false;
    }

    [[nodiscard]] std::size_t find_oldest_pending_mold_packet() const noexcept {
        std::size_t oldest = 0;
        for (std::size_t i = 1; i < pending_mold_count_; ++i) {
            if (pending_mold_[i].sequence < pending_mold_[oldest].sequence) oldest = i;
        }
        return oldest;
    }

    void remove_pending_mold_packet(std::size_t index) noexcept {
        if (index >= pending_mold_count_) return;
        pending_mold_[index] = pending_mold_[--pending_mold_count_];
    }

    void request_missing_mold_range(std::uint64_t now_ns, bool retry = false) noexcept {
        if (pending_mold_count_ == 0) return;
        const std::size_t oldest = find_oldest_pending_mold_packet();
        if (pending_mold_[oldest].sequence <= next_mold_sequence_) return;
        platform_.request_replay_range(next_mold_sequence_,
                                       pending_mold_[oldest].sequence - 1, now_ns, retry);
        mold_last_request_ns_ = now_ns;
    }

    template <typename MoldAdapterT>
    std::size_t process_mold_packet(const std::byte* data,
                                    std::size_t size,
                                    std::uint64_t sequence,
                                    std::uint16_t message_count,
                                    std::uint8_t line_flag,
                                    std::uint64_t ingest_ts_ns,
                                    std::uint64_t now_ns,
                                    MoldAdapterT& mold_adapter,
                                    bool replay_source) noexcept {
        if (!validate_mold_payload(data, size, message_count) ||
            sequence > UINT64_MAX - message_count) {
            ++stats_.parse_errors;
            return 0;
        }
        const std::byte* payload = data + 20;
        const std::size_t payload_len = size - 20;
        mold_adapter.set_next_seq(sequence);
        const std::uint64_t prev_malformed = driver_.metrics().malformed_packets;
        const std::size_t count = driver_.process_datagram(
            payload, payload_len, ingest_ts_ns,
            [&](const md::hotpath::CanonicalEnvelope& decoded) noexcept {
                auto env = decoded;
                if (replay_source) env.header.flags |= md::hotpath::kFlagRecovered;
                platform_.on_feed_packet(env, line_flag, now_ns);
            });
        if (driver_.metrics().malformed_packets > prev_malformed) {
            stats_.parse_errors += driver_.metrics().malformed_packets - prev_malformed;
        }
        if (replay_source) {
            platform_.on_replay_sequence_applied(sequence + message_count - 1);
        }
        stats_.envelopes_forwarded += count;
        return count;
    }

    template <typename MoldAdapterT>
    std::size_t drain_pending_mold_packets(std::uint64_t now_ns,
                                           MoldAdapterT& mold_adapter) noexcept {
        std::size_t count = 0;
        for (;;) {
            for (std::size_t i = 0; i < pending_mold_count_;) {
                if (pending_mold_[i].sequence < next_mold_sequence_) {
                    remove_pending_mold_packet(i);
                } else {
                    ++i;
                }
            }
            std::size_t found = pending_mold_count_;
            for (std::size_t i = 0; i < pending_mold_count_; ++i) {
                if (pending_mold_[i].sequence == next_mold_sequence_) {
                    found = i;
                    break;
                }
            }
            if (found == pending_mold_count_) break;
            const auto packet = pending_mold_[found];
            remove_pending_mold_packet(found);
            count += process_mold_packet(packet.bytes.data(), packet.size, packet.sequence,
                                         packet.message_count, packet.line_flag,
                                         packet.ingest_ts_ns, now_ns, mold_adapter,
                                         packet.replay_source);
            next_mold_sequence_ += packet.message_count;
        }
        if (pending_mold_count_ == 0) {
            mold_gap_started_ns_ = 0;
            mold_last_request_ns_ = 0;
        } else {
            if (mold_gap_started_ns_ == 0) mold_gap_started_ns_ = now_ns;
            request_missing_mold_range(now_ns);
        }
        return count;
    }

public:
    // Runs a clean, non-busy-waiting ingest loop against a UdpDatagramSource until
    // `source.request_stop()` or `end_of_session()` is reached.
    template <typename MoldAdapterT>
    void run_moldudp64_loop(UdpDatagramSource& udp_source,
                            MoldAdapterT& mold_adapter,
                            std::size_t batch_size = 64,
                            int poll_timeout_ms = 50) noexcept {
        while (!udp_source.stop_requested() && !end_of_session_) {
            if (!udp_source.wait_readable(poll_timeout_ms)) {
                continue;
            }
            const auto now_ns = static_cast<std::uint64_t>(
                std::chrono::duration_cast<std::chrono::nanoseconds>(
                    std::chrono::steady_clock::now().time_since_epoch())
                    .count());
            (void)poll_moldudp64_batch(batch_size, mold_adapter, now_ns);
            stats_.packets_dropped_os = udp_source.os_packets_dropped();
            stats_.recv_errors = udp_source.recv_error_count();
        }
    }

    void sync_udp_stats(const UdpDatagramSource& udp_source) noexcept {
        stats_.packets_dropped_os = udp_source.os_packets_dropped();
        stats_.recv_errors = udp_source.recv_error_count();
        stats_.packets_filtered_source = udp_source.filtered_source_count();
    }

    [[nodiscard]] bool end_of_session() const noexcept { return end_of_session_; }
    [[nodiscard]] const IngestStats& stats() const noexcept { return stats_; }
    [[nodiscard]] const md::adapters::AdapterMetrics& adapter_metrics() const noexcept {
        return driver_.metrics();
    }

private:
    IDatagramSource& source_;
    md::adapters::FeedSessionDriver driver_;
    PlatformT& platform_;
    std::array<std::byte, MaxDatagramBytes> rx_buf_{};
    std::array<PendingMoldPacket, kMoldReorderCapacity> pending_mold_{};
    IngestStats stats_{};
    bool end_of_session_{false};
    bool session_initialized_{false};
    std::array<char, 10> current_session_{};
    std::size_t pending_mold_count_{0};
    std::uint64_t next_mold_sequence_{0};
    std::uint64_t mold_gap_started_ns_{0};
    std::uint64_t mold_last_request_ns_{0};
};

}  // namespace md::ingest
