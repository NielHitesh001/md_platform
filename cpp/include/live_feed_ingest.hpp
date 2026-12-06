#pragma once

#include "marketdata_pipeline.hpp"
#include "venue_adapter.hpp"

#include <arpa/inet.h>
#include <array>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <fcntl.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

namespace md::ingest {

struct DatagramPacket {
    const std::byte* data{nullptr};
    std::size_t size{0};
    std::uint8_t line_flag{md::hotpath::kFlagLineA};
    std::uint64_t nic_ingest_ts_ns{0};
};

struct IngestStats {
    std::uint64_t datagrams_received{0};
    std::uint64_t bytes_received{0};
    std::uint64_t envelopes_forwarded{0};
    std::uint64_t empty_polls{0};
    std::uint64_t packets_dropped_sim{0};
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
class UdpDatagramSource final : public IDatagramSource {
public:
    explicit UdpDatagramSource(std::uint8_t line_flag = md::hotpath::kFlagLineA) noexcept
        : line_flag_(line_flag) {}

    ~UdpDatagramSource() override { close_socket(); }

    UdpDatagramSource(const UdpDatagramSource&) = delete;
    UdpDatagramSource& operator=(const UdpDatagramSource&) = delete;

    [[nodiscard]] bool bind_udp(const char* bind_ip,
                                std::uint16_t port,
                                const char* multicast_group = nullptr) noexcept {
        close_socket();
        fd_ = ::socket(AF_INET, SOCK_DGRAM, 0);
        if (fd_ < 0) return false;

        int reuse = 1;
        (void)::setsockopt(fd_, SOL_SOCKET, SO_REUSEADDR, &reuse, sizeof(reuse));

        const int flags = ::fcntl(fd_, F_GETFL, 0);
        if (flags < 0 || ::fcntl(fd_, F_SETFL, flags | O_NONBLOCK) < 0) {
            close_socket();
            return false;
        }

        sockaddr_in addr{};
        addr.sin_family = AF_INET;
        addr.sin_port = htons(port);
        if (bind_ip == nullptr || std::strcmp(bind_ip, "0.0.0.0") == 0) {
            addr.sin_addr.s_addr = htonl(INADDR_ANY);
        } else if (::inet_pton(AF_INET, bind_ip, &addr.sin_addr) != 1) {
            close_socket();
            return false;
        }

        if (::bind(fd_, reinterpret_cast<const sockaddr*>(&addr), sizeof(addr)) < 0) {
            close_socket();
            return false;
        }

        if (multicast_group != nullptr && multicast_group[0] != '\0') {
            ip_mreq mreq{};
            if (::inet_pton(AF_INET, multicast_group, &mreq.imr_multiaddr) != 1) {
                close_socket();
                return false;
            }
            mreq.imr_interface.s_addr = addr.sin_addr.s_addr;
            if (::setsockopt(fd_, IPPROTO_IP, IP_ADD_MEMBERSHIP, &mreq, sizeof(mreq)) < 0) {
                close_socket();
                return false;
            }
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

    [[nodiscard]] bool poll_datagram(std::byte* buf,
                                     std::size_t buf_cap,
                                     DatagramPacket& out_pkt) noexcept override {
        if (fd_ < 0 || buf == nullptr || buf_cap == 0) return false;
        const ssize_t n = ::recvfrom(fd_, buf, buf_cap, 0, nullptr, nullptr);
        if (n <= 0) return false;

        out_pkt = DatagramPacket{
            .data = buf,
            .size = static_cast<std::size_t>(n),
            .line_flag = line_flag_,
            .nic_ingest_ts_ns = ++synthetic_nic_ts_ns_,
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
    int fd_{-1};
    std::uint8_t line_flag_;
    std::uint64_t synthetic_nic_ts_ns_{1'000'000'000ULL};
};

// High-fidelity recorded datagram source with optional deterministic packet-loss injection.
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

    [[nodiscard]] bool poll_datagram(std::byte* buf,
                                     std::size_t buf_cap,
                                     DatagramPacket& out_pkt) noexcept override {
        while (cursor_ < count_) {
            const auto& pkt = packets_[cursor_++];
            if (drop_index_ != 0 && cursor_ == drop_index_) {
                ++dropped_count_;
                continue;
            }
            if (pkt.size > buf_cap) return false;
            std::memcpy(buf, pkt.bytes.data(), pkt.size);
            out_pkt = DatagramPacket{
                .data = buf,
                .size = pkt.size,
                .line_flag = pkt.line_flag,
                .nic_ingest_ts_ns = pkt.nic_ts_ns,
            };
            return true;
        }
        return false;
    }

    [[nodiscard]] std::uint64_t dropped_count() const noexcept { return dropped_count_; }

private:
    struct Slot {
        std::array<std::byte, MaxPacketBytes> bytes{};
        std::size_t size{0};
        std::uint8_t line_flag{md::hotpath::kFlagLineA};
        std::uint64_t nic_ts_ns{0};
    };

    std::array<Slot, MaxPackets> packets_{};
    std::size_t count_{0};
    std::size_t cursor_{0};
    std::size_t drop_index_{0};
    std::uint64_t dropped_count_{0};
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
    // 10-byte session + 8-byte BE sequence + 2-byte BE msg_count) and updates adapter sequence.
    template <typename MoldAdapterT>
    std::size_t poll_moldudp64_batch(std::size_t max_datagrams,
                                     MoldAdapterT& mold_adapter,
                                     std::uint64_t now_ns) noexcept {
        std::size_t total_envelopes = 0;
        for (std::size_t i = 0; i < max_datagrams; ++i) {
            DatagramPacket pkt{};
            if (!source_.poll_datagram(rx_buf_.data(), rx_buf_.size(), pkt)) {
                ++stats_.empty_polls;
                break;
            }
            if (pkt.size < 20) continue;
            ++stats_.datagrams_received;
            stats_.bytes_received += pkt.size;
            const std::uint64_t seq = md::adapters::read_be64(pkt.data + 10);
            mold_adapter.set_next_seq(seq);
            const std::size_t n = driver_.process_datagram(
                pkt.data + 20,
                pkt.size - 20,
                pkt.nic_ingest_ts_ns,
                [&](const md::hotpath::CanonicalEnvelope& env) noexcept {
                    platform_.on_feed_packet(env, pkt.line_flag, now_ns);
                });
            stats_.envelopes_forwarded += n;
            total_envelopes += n;
        }
        return total_envelopes;
    }

    [[nodiscard]] const IngestStats& stats() const noexcept { return stats_; }
    [[nodiscard]] const md::adapters::AdapterMetrics& adapter_metrics() const noexcept {
        return driver_.metrics();
    }

private:
    IDatagramSource& source_;
    md::adapters::FeedSessionDriver driver_;
    PlatformT& platform_;
    std::array<std::byte, MaxDatagramBytes> rx_buf_{};
    IngestStats stats_{};
};

}  // namespace md::ingest
