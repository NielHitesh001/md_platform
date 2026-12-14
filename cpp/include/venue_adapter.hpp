#pragma once

#include "marketdata_hotpath.hpp"

#include <cstddef>
#include <cstdint>
#include <cstring>

namespace md::adapters {

enum class DecodeStatus : std::uint8_t {
    Ok = 0,
    NeedMoreData = 1,
    UnsupportedMessage = 2,
    MalformedPacket = 3,
};

struct DecodeResult {
    DecodeStatus status{DecodeStatus::NeedMoreData};
    std::size_t bytes_consumed{0};
    md::hotpath::CanonicalEnvelope envelope{};
    bool unknown_order{false};
    bool order_table_full{false};
};

struct AdapterMetrics {
    std::uint64_t messages_decoded{0};
    std::uint64_t unsupported_messages{0};
    std::uint64_t malformed_packets{0};
    std::uint64_t unknown_orders{0};
    std::uint64_t order_table_full{0};
};

// Endian-safe, strict-aliasing-safe binary readers (zero allocation, noexcept).
[[nodiscard]] inline std::uint16_t read_be16(const std::byte* p) noexcept {
    std::uint16_t v = 0;
    std::memcpy(&v, p, sizeof(v));
    if constexpr (__BYTE_ORDER__ == __ORDER_LITTLE_ENDIAN__) {
        return static_cast<std::uint16_t>((v >> 8) | (v << 8));
    }
    return v;
}

[[nodiscard]] inline std::uint32_t read_be32(const std::byte* p) noexcept {
    std::uint32_t v = 0;
    std::memcpy(&v, p, sizeof(v));
    if constexpr (__BYTE_ORDER__ == __ORDER_LITTLE_ENDIAN__) {
        return ((v & 0x000000FFU) << 24) | ((v & 0x0000FF00U) << 8) |
               ((v & 0x00FF0000U) >> 8) | ((v & 0xFF000000U) >> 24);
    }
    return v;
}

[[nodiscard]] inline std::uint64_t read_be48(const std::byte* p) noexcept {
    std::uint64_t v = 0;
    for (std::size_t i = 0; i < 6; ++i) {
        v = (v << 8) | static_cast<std::uint8_t>(p[i]);
    }
    return v;
}

[[nodiscard]] inline std::uint64_t read_be64(const std::byte* p) noexcept {
    std::uint64_t v = 0;
    std::memcpy(&v, p, sizeof(v));
    if constexpr (__BYTE_ORDER__ == __ORDER_LITTLE_ENDIAN__) {
        return ((v & 0x00000000000000FFULL) << 56) |
               ((v & 0x000000000000FF00ULL) << 40) |
               ((v & 0x0000000000FF0000ULL) << 24) |
               ((v & 0x00000000FF000000ULL) << 8) |
               ((v & 0x000000FF00000000ULL) >> 8) |
               ((v & 0x0000FF0000000000ULL) >> 24) |
               ((v & 0x00FF000000000000ULL) >> 40) |
               ((v & 0xFF00000000000000ULL) >> 56);
    }
    return v;
}

[[nodiscard]] inline std::uint16_t read_le16(const std::byte* p) noexcept {
    std::uint16_t v = 0;
    std::memcpy(&v, p, sizeof(v));
    if constexpr (__BYTE_ORDER__ == __ORDER_BIG_ENDIAN__) {
        return static_cast<std::uint16_t>((v >> 8) | (v << 8));
    }
    return v;
}

[[nodiscard]] inline std::uint32_t read_le32(const std::byte* p) noexcept {
    std::uint32_t v = 0;
    std::memcpy(&v, p, sizeof(v));
    if constexpr (__BYTE_ORDER__ == __ORDER_BIG_ENDIAN__) {
        return ((v & 0x000000FFU) << 24) | ((v & 0x0000FF00U) << 8) |
               ((v & 0x00FF0000U) >> 8) | ((v & 0xFF000000U) >> 24);
    }
    return v;
}

[[nodiscard]] inline std::int64_t read_le64_i64(const std::byte* p) noexcept {
    std::uint64_t v = 0;
    std::memcpy(&v, p, sizeof(v));
    if constexpr (__BYTE_ORDER__ == __ORDER_BIG_ENDIAN__) {
        v = ((v & 0x00000000000000FFULL) << 56) |
            ((v & 0x000000000000FF00ULL) << 40) |
            ((v & 0x0000000000FF0000ULL) << 24) |
            ((v & 0x00000000FF000000ULL) << 8) |
            ((v & 0x000000FF00000000ULL) >> 8) |
            ((v & 0x0000FF0000000000ULL) >> 24) |
            ((v & 0x00FF000000000000ULL) >> 40) |
            ((v & 0xFF00000000000000ULL) >> 56);
    }
    std::int64_t out = 0;
    std::memcpy(&out, &v, sizeof(out));
    return out;
}

[[nodiscard]] inline std::uint64_t read_le64(const std::byte* p) noexcept {
    return static_cast<std::uint64_t>(read_le64_i64(p));
}

// Abstract interface for concrete venue binary protocol adapters.
// Completely decoupled from TickerPlantPartition / MarketDataPlatform internals;
// produces fixed-size CanonicalEnvelope structs with zero dynamic allocation.
class IVenueProtocolAdapter {
public:
    virtual ~IVenueProtocolAdapter() = default;

    [[nodiscard]] virtual std::uint32_t venue_id() const noexcept = 0;

    // Decodes a single protocol message starting at `data[0..len)`.
    // On Ok or UnsupportedMessage, `bytes_consumed` advances past the message frame.
    [[nodiscard]] virtual DecodeResult decode_next(
        const std::byte* data,
        std::size_t len,
        std::uint64_t nic_ingest_ts_ns) noexcept = 0;
};

// Zero-allocation packet/datagram decoder loop that frames multi-message buffers
// and forwards decoded CanonicalEnvelopes to a hot-path callback.
class FeedSessionDriver {
public:
    explicit FeedSessionDriver(IVenueProtocolAdapter& adapter) noexcept : adapter_(adapter) {}

    template <typename EmitFn>
    std::size_t process_datagram(const std::byte* data,
                                 std::size_t len,
                                 std::uint64_t nic_ingest_ts_ns,
                                 EmitFn&& emit) noexcept {
        return process_datagram(
            data, len, nic_ingest_ts_ns, emit, [](std::uint64_t) noexcept {});
    }

    template <typename EmitFn, typename OnSkippedSeqFn>
    std::size_t process_datagram(const std::byte* data,
                                 std::size_t len,
                                 std::uint64_t nic_ingest_ts_ns,
                                 EmitFn&& emit,
                                 OnSkippedSeqFn&& on_skipped_seq) noexcept {
        std::size_t offset = 0;
        std::size_t emitted = 0;
        while (offset < len) {
            const auto res = adapter_.decode_next(data + offset, len - offset, nic_ingest_ts_ns);
            if (res.unknown_order) {
                ++metrics_.unknown_orders;
            }
            if (res.order_table_full) {
                ++metrics_.order_table_full;
            }
            if (res.status == DecodeStatus::Ok) {
                ++metrics_.messages_decoded;
                emit(res.envelope);
                ++emitted;
            } else if (res.status == DecodeStatus::UnsupportedMessage) {
                ++metrics_.unsupported_messages;
                if (res.envelope.header.venue_seq != 0) {
                    on_skipped_seq(res.envelope.header.venue_seq);
                }
            } else if (res.status == DecodeStatus::NeedMoreData) {
                break;
            } else {
                ++metrics_.malformed_packets;
                break;
            }
            if (res.bytes_consumed == 0) {
                ++metrics_.malformed_packets;
                break;
            }
            offset += res.bytes_consumed;
        }
        return emitted;
    }

    [[nodiscard]] const AdapterMetrics& metrics() const noexcept { return metrics_; }

private:
    IVenueProtocolAdapter& adapter_;
    AdapterMetrics metrics_{};
};

}  // namespace md::adapters
