#pragma once

#include "venue_adapter.hpp"

#include <array>
#include <cstddef>
#include <cstdint>

namespace md::adapters {

// Nasdaq ITCH 5.0-style binary adapter (2-byte BE length-prefixed messages, MoldUDP64 framing).
// Maps ITCH Add ('A'), Execute ('E'), Cancel ('X'), Delete ('D'), and Replace ('U') into CanonicalEnvelope
// with zero dynamic allocation and fixed-point 1e-9 price scaling.
template <std::size_t MaxActiveOrders = 4096>
class Itch50Adapter final : public IVenueProtocolAdapter {
public:
    explicit Itch50Adapter(std::uint32_t venue_id = 1,
                           std::uint64_t initial_seq = 1) noexcept
        : venue_id_(venue_id), next_seq_(initial_seq) {}

    [[nodiscard]] std::uint32_t venue_id() const noexcept override { return venue_id_; }

    // Called by MoldUDP64 framing layer when a packet header specifies the starting sequence.
    void set_next_seq(std::uint64_t seq) noexcept { next_seq_ = seq; }
    [[nodiscard]] std::uint64_t next_seq() const noexcept { return next_seq_; }
    [[nodiscard]] std::uint64_t unknown_order_count() const noexcept { return unknown_order_events_; }
    [[nodiscard]] std::uint64_t table_full_count() const noexcept { return table_full_events_; }
    [[nodiscard]] std::size_t active_orders() const noexcept { return active_orders_; }

    [[nodiscard]] DecodeResult decode_next(
        const std::byte* data,
        std::size_t len,
        std::uint64_t nic_ingest_ts_ns) noexcept override {
        if (len < 2) {
            return DecodeResult{.status = DecodeStatus::NeedMoreData};
        }
        const std::uint16_t msg_len = read_be16(data);
        if (msg_len == 0) {
            return DecodeResult{.status = DecodeStatus::MalformedPacket};
        }
        if (len < static_cast<std::size_t>(2U + msg_len)) {
            return DecodeResult{.status = DecodeStatus::NeedMoreData};
        }

        const std::byte* body = data + 2;
        const std::size_t frame_bytes = static_cast<std::size_t>(2U + msg_len);
        const char msg_type = static_cast<char>(body[0]);
        const std::uint64_t seq = next_seq_++;

        if (msg_type == 'A') {
            if (msg_len < 36) return DecodeResult{.status = DecodeStatus::MalformedPacket};
            const std::uint16_t locate = read_be16(body + 1);
            const std::uint64_t exch_ts = read_be48(body + 5);
            const std::uint64_t order_ref = read_be64(body + 11);
            const std::uint8_t side = (static_cast<char>(body[19]) == 'S') ? 1U : 0U;
            const std::uint32_t shares = read_be32(body + 20);
            const std::int64_t price_ns = static_cast<std::int64_t>(read_be32(body + 32)) * 100'000LL;

            const bool tracked = track_order(order_ref, price_ns, side, shares);
            auto env = make_equity_env(locate, seq, exch_ts, nic_ingest_ts_ns,
                                       order_ref, price_ns, shares, side, /*action=*/0);
            if (!tracked) {
                env.header.flags |= md::hotpath::kFlagStale;
            }
            return DecodeResult{
                .status = DecodeStatus::Ok,
                .bytes_consumed = frame_bytes,
                .envelope = env,
                .order_table_full = !tracked,
            };
        }

        if (msg_type == 'E') {
            if (msg_len < 31) return DecodeResult{.status = DecodeStatus::MalformedPacket};
            const std::uint16_t locate = read_be16(body + 1);
            const std::uint64_t exch_ts = read_be48(body + 5);
            const std::uint64_t order_ref = read_be64(body + 11);
            const std::uint32_t exec_shares = read_be32(body + 19);

            std::int64_t price_ns = 0;
            std::uint8_t side = 0;
            std::uint32_t tracked_shares = 0;
            if (!lookup_order(order_ref, price_ns, side, tracked_shares)) {
                return make_unknown_order_result(frame_bytes, seq);
            }
            reduce_or_remove_order(order_ref, exec_shares);
            return DecodeResult{
                .status = DecodeStatus::Ok,
                .bytes_consumed = frame_bytes,
                .envelope = make_equity_env(locate, seq, exch_ts, nic_ingest_ts_ns,
                                            order_ref, price_ns, exec_shares, side, /*action=*/3),
            };
        }

        if (msg_type == 'X') {
            if (msg_len < 23) return DecodeResult{.status = DecodeStatus::MalformedPacket};
            const std::uint16_t locate = read_be16(body + 1);
            const std::uint64_t exch_ts = read_be48(body + 5);
            const std::uint64_t order_ref = read_be64(body + 11);
            const std::uint32_t cancel_shares = read_be32(body + 19);

            std::int64_t price_ns = 0;
            std::uint8_t side = 0;
            std::uint32_t tracked_shares = 0;
            if (!lookup_order(order_ref, price_ns, side, tracked_shares)) {
                return make_unknown_order_result(frame_bytes, seq);
            }
            reduce_or_remove_order(order_ref, cancel_shares);
            return DecodeResult{
                .status = DecodeStatus::Ok,
                .bytes_consumed = frame_bytes,
                .envelope = make_equity_env(locate, seq, exch_ts, nic_ingest_ts_ns,
                                            order_ref, price_ns, cancel_shares, side, /*action=*/2),
            };
        }

        if (msg_type == 'D') {
            if (msg_len < 19) return DecodeResult{.status = DecodeStatus::MalformedPacket};
            const std::uint16_t locate = read_be16(body + 1);
            const std::uint64_t exch_ts = read_be48(body + 5);
            const std::uint64_t order_ref = read_be64(body + 11);

            std::int64_t price_ns = 0;
            std::uint8_t side = 0;
            std::uint32_t shares = 0;
            if (!lookup_order(order_ref, price_ns, side, shares) || shares == 0) {
                return make_unknown_order_result(frame_bytes, seq);
            }
            remove_order(order_ref);
            return DecodeResult{
                .status = DecodeStatus::Ok,
                .bytes_consumed = frame_bytes,
                .envelope = make_equity_env(locate, seq, exch_ts, nic_ingest_ts_ns,
                                            order_ref, price_ns, shares, side, /*action=*/2),
            };
        }

        if (msg_type == 'U') {
            if (msg_len < 35) return DecodeResult{.status = DecodeStatus::MalformedPacket};
            const std::uint16_t locate = read_be16(body + 1);
            const std::uint64_t exch_ts = read_be48(body + 5);
            const std::uint64_t orig_ref = read_be64(body + 11);
            const std::uint64_t new_ref = read_be64(body + 19);
            const std::uint32_t shares = read_be32(body + 27);
            const std::int64_t price_ns = static_cast<std::int64_t>(read_be32(body + 31)) * 100'000LL;

            std::int64_t old_px = 0;
            std::uint8_t side = 0;
            std::uint32_t old_shares = 0;
            if (!lookup_order(orig_ref, old_px, side, old_shares) || old_shares == 0) {
                return make_unknown_order_result(frame_bytes, seq);
            }
            remove_order(orig_ref);
            const bool tracked = track_order(new_ref, price_ns, side, shares);
            auto env = make_equity_env(locate, seq, exch_ts, nic_ingest_ts_ns,
                                       new_ref, price_ns, shares, side, /*action=*/1,
                                       old_px, old_shares);
            if (!tracked) {
                env.header.flags |= md::hotpath::kFlagStale;
            }
            return DecodeResult{
                .status = DecodeStatus::Ok,
                .bytes_consumed = frame_bytes,
                .envelope = env,
                .order_table_full = !tracked,
            };
        }

        DecodeResult unsupported{};
        unsupported.status = DecodeStatus::UnsupportedMessage;
        unsupported.bytes_consumed = frame_bytes;
        unsupported.envelope.header.venue_seq = seq;
        return unsupported;
    }

private:
    struct OrderSlot {
        std::uint64_t order_ref{0};
        std::int64_t price_ns{0};
        std::uint32_t shares{0};
        std::uint8_t side{0};
        bool occupied{false};
    };

    [[nodiscard]] DecodeResult make_unknown_order_result(std::size_t frame_bytes,
                                                         std::uint64_t seq) noexcept {
        ++unknown_order_events_;
        DecodeResult skipped{};
        skipped.status = DecodeStatus::UnsupportedMessage;
        skipped.bytes_consumed = frame_bytes;
        skipped.envelope.header.venue_seq = seq;
        skipped.unknown_order = true;
        return skipped;
    }

    bool track_order(std::uint64_t order_ref,
                     std::int64_t price_ns,
                     std::uint8_t side,
                     std::uint32_t shares) noexcept {
        const auto idx = order_ref % MaxActiveOrders;
        for (std::size_t i = 0; i < MaxActiveOrders; ++i) {
            auto& s = orders_[(idx + i) % MaxActiveOrders];
            if (!s.occupied) {
                s.order_ref = order_ref;
                s.price_ns = price_ns;
                s.shares = shares;
                s.side = side;
                s.occupied = true;
                ++active_orders_;
                return true;
            }
            if (s.order_ref == order_ref) {
                s.price_ns = price_ns;
                s.shares = shares;
                s.side = side;
                return true;
            }
        }
        ++table_full_events_;
        return false;
    }

    bool lookup_order(std::uint64_t order_ref,
                      std::int64_t& out_px,
                      std::uint8_t& out_side,
                      std::uint32_t& out_shares) const noexcept {
        const auto idx = order_ref % MaxActiveOrders;
        for (std::size_t i = 0; i < MaxActiveOrders; ++i) {
            const auto& s = orders_[(idx + i) % MaxActiveOrders];
            if (!s.occupied) return false;
            if (s.order_ref == order_ref) {
                out_px = s.price_ns;
                out_side = s.side;
                out_shares = s.shares;
                return true;
            }
        }
        return false;
    }

    void remove_at_slot(std::size_t hole) noexcept {
        std::size_t j = (hole + 1) % MaxActiveOrders;
        while (orders_[j].occupied) {
            const std::size_t natural = orders_[j].order_ref % MaxActiveOrders;
            const std::size_t dist_hole = (hole + MaxActiveOrders - natural) % MaxActiveOrders;
            const std::size_t dist_j = (j + MaxActiveOrders - natural) % MaxActiveOrders;
            if (dist_hole < dist_j) {
                orders_[hole] = orders_[j];
                hole = j;
            }
            j = (j + 1) % MaxActiveOrders;
            if (j == hole) break;
        }
        orders_[hole] = OrderSlot{};
        if (active_orders_ > 0) --active_orders_;
    }

    void remove_order(std::uint64_t order_ref) noexcept {
        const auto idx = order_ref % MaxActiveOrders;
        for (std::size_t i = 0; i < MaxActiveOrders; ++i) {
            const std::size_t pos = (idx + i) % MaxActiveOrders;
            if (!orders_[pos].occupied) return;
            if (orders_[pos].order_ref == order_ref) {
                remove_at_slot(pos);
                return;
            }
        }
    }

    void reduce_or_remove_order(std::uint64_t order_ref, std::uint32_t delta) noexcept {
        const auto idx = order_ref % MaxActiveOrders;
        for (std::size_t i = 0; i < MaxActiveOrders; ++i) {
            const std::size_t pos = (idx + i) % MaxActiveOrders;
            if (!orders_[pos].occupied) return;
            if (orders_[pos].order_ref == order_ref) {
                if (delta >= orders_[pos].shares) {
                    remove_at_slot(pos);
                } else {
                    orders_[pos].shares -= delta;
                }
                return;
            }
        }
    }

    [[nodiscard]] static md::hotpath::CanonicalEnvelope make_equity_env(
        std::uint16_t stock_locate,
        std::uint64_t venue_seq,
        std::uint64_t exchange_ts_ns,
        std::uint64_t ingest_ts_ns,
        std::uint64_t order_ref,
        std::int64_t price_ns,
        std::uint32_t shares,
        std::uint8_t side,
        std::uint8_t action,
        std::int64_t old_price_ns = 0,
        std::uint32_t old_size = 0) noexcept {
        md::hotpath::CanonicalEnvelope env{};
        env.header.msg_type = md::hotpath::MsgType::EquityL3;
        env.header.asset_class = md::hotpath::AssetClass::Equity;
        env.header.instrument_id = stock_locate;
        env.header.venue_seq = venue_seq;
        env.header.exchange_ts_ns = exchange_ts_ns;
        env.header.ingest_ts_ns = ingest_ts_ns;
        env.set_payload(md::hotpath::EquityL3Payload{
            .order_id = order_ref,
            .price_ns = price_ns,
            .size = shares,
            .side = side,
            .action = action,
            .old_price_ns = old_price_ns,
            .old_size = old_size,
        });
        return env;
    }

    std::uint32_t venue_id_;
    std::uint64_t next_seq_;
    std::size_t active_orders_{0};
    std::uint64_t unknown_order_events_{0};
    std::uint64_t table_full_events_{0};
    std::array<OrderSlot, MaxActiveOrders> orders_{};
};

}  // namespace md::adapters
