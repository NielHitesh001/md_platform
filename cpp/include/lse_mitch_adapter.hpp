#pragma once

#include "venue_adapter.hpp"

#include <array>
#include <cstddef>
#include <cstdint>

namespace md::adapters {

// Simplified LSE MITCH / MillenniumIT-style Equities L3 adapter (little-endian).
// Implements frozen IVenueProtocolAdapter with zero dynamic allocation.
template <std::size_t MaxActiveOrders = 4096>
class LseMitchAdapter final : public IVenueProtocolAdapter {
public:
    explicit LseMitchAdapter(std::uint32_t venue_id = 4,
                             std::uint64_t initial_seq = 1) noexcept
        : venue_id_(venue_id), next_seq_(initial_seq) {}

    [[nodiscard]] std::uint32_t venue_id() const noexcept override { return venue_id_; }
    [[nodiscard]] std::uint64_t order_table_overflows() const noexcept { return order_table_overflows_; }
    void set_next_seq(std::uint64_t seq) noexcept { next_seq_ = seq; }

    [[nodiscard]] DecodeResult decode_next(
        const std::byte* data,
        std::size_t len,
        std::uint64_t nic_ingest_ts_ns) noexcept override {
        if (len < 3) {
            return DecodeResult{.status = DecodeStatus::NeedMoreData};
        }
        const std::uint16_t msg_len = read_le16(data);
        if (msg_len < 3) {
            return DecodeResult{.status = DecodeStatus::MalformedPacket};
        }
        if (len < msg_len) {
            return DecodeResult{.status = DecodeStatus::NeedMoreData};
        }

        const char msg_type = static_cast<char>(data[2]);
        const std::uint64_t seq = next_seq_++;

        if (msg_type == 'A') {
            if (msg_len < 36) return DecodeResult{.status = DecodeStatus::MalformedPacket};
            const std::uint64_t exch_ts = read_le64(data + 3);
            const std::uint64_t order_id = read_le64(data + 11);
            const std::uint8_t side = (static_cast<char>(data[19]) == 'S') ? 1U : 0U;
            const std::uint32_t qty = read_le32(data + 20);
            const std::uint32_t inst = read_le32(data + 24);
            const std::int64_t price_ns = read_le64_i64(data + 28);

            track_order(order_id, price_ns, qty, side);
            return DecodeResult{
                .status = DecodeStatus::Ok,
                .bytes_consumed = msg_len,
                .envelope = make_eq_env(inst, seq, exch_ts, nic_ingest_ts_ns,
                                        order_id, price_ns, qty, side, /*action=*/0),
            };
        }

        if (msg_type == 'D') {
            if (msg_len < 23) return DecodeResult{.status = DecodeStatus::MalformedPacket};
            const std::uint64_t exch_ts = read_le64(data + 3);
            const std::uint64_t order_id = read_le64(data + 11);
            const std::uint32_t inst = read_le32(data + 19);

            std::int64_t price_ns = 0;
            std::uint32_t qty = 0;
            std::uint8_t side = 0;
            lookup_order(order_id, price_ns, qty, side);
            erase_order(order_id);
            return DecodeResult{
                .status = DecodeStatus::Ok,
                .bytes_consumed = msg_len,
                .envelope = make_eq_env(inst, seq, exch_ts, nic_ingest_ts_ns,
                                        order_id, price_ns, qty, side, /*action=*/2),
            };
        }

        return DecodeResult{
            .status = DecodeStatus::UnsupportedMessage,
            .bytes_consumed = msg_len,
        };
    }

private:
    static constexpr std::size_t kTableCapacity = MaxActiveOrders * 2;
    static constexpr std::size_t kMaxProbe = (kTableCapacity < 32) ? kTableCapacity : 32;
    struct OrderSlot {
        std::uint64_t order_id{0};
        std::int64_t price_ns{0};
        std::uint32_t size{0};
        std::uint8_t side{0};
        bool occupied{false};
        bool deleted{false};
    };

    void track_order(std::uint64_t order_id,
                     std::int64_t price_ns,
                     std::uint32_t size,
                     std::uint8_t side) noexcept {
        const auto idx = order_id % kTableCapacity;
        std::size_t tombstone = kTableCapacity;
        for (std::size_t i = 0; i < kMaxProbe; ++i) {
            auto& s = orders_[(idx + i) % kTableCapacity];
            if (s.occupied && s.order_id == order_id) {
                tombstone = (idx + i) % kTableCapacity;
                break;
            }
            if (s.deleted && tombstone == kTableCapacity) tombstone = (idx + i) % kTableCapacity;
            if (!s.occupied && !s.deleted) {
                if (tombstone == kTableCapacity) tombstone = (idx + i) % kTableCapacity;
                orders_[tombstone] = OrderSlot{order_id, price_ns, size, side, true, false};
                return;
            }
        }
        if (tombstone != kTableCapacity) {
            orders_[tombstone] = OrderSlot{order_id, price_ns, size, side, true, false};
            return;
        }
        ++order_table_overflows_;
    }

    void lookup_order(std::uint64_t order_id,
                      std::int64_t& out_px,
                      std::uint32_t& out_sz,
                      std::uint8_t& out_side) const noexcept {
        const auto idx = order_id % kTableCapacity;
        for (std::size_t i = 0; i < kMaxProbe; ++i) {
            const auto& s = orders_[(idx + i) % kTableCapacity];
            if (!s.occupied && !s.deleted) return;
            if (s.order_id == order_id) {
                out_px = s.price_ns;
                out_sz = s.size;
                out_side = s.side;
                return;
            }
        }
    }

    void erase_order(std::uint64_t order_id) noexcept {
        const auto idx = order_id % kTableCapacity;
        for (std::size_t i = 0; i < kMaxProbe; ++i) {
            auto& s = orders_[(idx + i) % kTableCapacity];
            if (!s.occupied && !s.deleted) return;
            if (s.occupied && s.order_id == order_id) {
                s.occupied = false;
                s.deleted = true;
                return;
            }
        }
    }

    [[nodiscard]] static md::hotpath::CanonicalEnvelope make_eq_env(
        std::uint32_t inst,
        std::uint64_t venue_seq,
        std::uint64_t exch_ts,
        std::uint64_t ingest_ts,
        std::uint64_t order_id,
        std::int64_t price_ns,
        std::uint32_t qty,
        std::uint8_t side,
        std::uint8_t action) noexcept {
        md::hotpath::CanonicalEnvelope env{};
        env.header.msg_type = md::hotpath::MsgType::EquityL3;
        env.header.asset_class = md::hotpath::AssetClass::Equity;
        env.header.instrument_id = inst;
        env.header.venue_seq = venue_seq;
        env.header.exchange_ts_ns = exch_ts;
        env.header.ingest_ts_ns = ingest_ts;
        env.set_payload(md::hotpath::EquityL3Payload{
            .order_id = order_id,
            .price_ns = price_ns,
            .size = qty,
            .side = side,
            .action = action,
        });
        return env;
    }

    std::uint32_t venue_id_;
    std::uint64_t next_seq_;
    std::array<OrderSlot, kTableCapacity> orders_{};
    std::uint64_t order_table_overflows_{0};
};

}  // namespace md::adapters
