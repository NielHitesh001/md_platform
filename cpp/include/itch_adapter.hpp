#pragma once

#include "venue_adapter.hpp"

#include <array>
#include <cstddef>
#include <cstdint>

namespace md::adapters {

// Nasdaq ITCH 5.0-style binary adapter (2-byte BE length-prefixed messages, MoldUDP64 framing).
// Maps ITCH Add ('A'/'F'), Execute ('E'/'C'), Cancel ('X'), Delete ('D'), and Replace ('U') into CanonicalEnvelope
// with zero dynamic allocation and fixed-point 1e-9 price scaling.
template <std::size_t MaxActiveOrders = 4096>
class Itch50Adapter final : public IVenueProtocolAdapter {
public:
    explicit Itch50Adapter(std::uint32_t venue_id = 1,
                           std::uint64_t initial_seq = 1) noexcept
        : venue_id_(venue_id), next_seq_(initial_seq) {}

    [[nodiscard]] std::uint32_t venue_id() const noexcept override { return venue_id_; }
    [[nodiscard]] std::uint64_t order_table_overflows() const noexcept { return order_table_overflows_; }
    [[nodiscard]] std::uint64_t table_full_count() const noexcept { return order_table_overflows_; }
    [[nodiscard]] std::uint64_t unknown_order_count() const noexcept { return unknown_order_events_; }

    // Called by MoldUDP64 framing layer when a packet header specifies the starting sequence.
    void set_next_seq(std::uint64_t seq) noexcept { next_seq_ = seq; }
    [[nodiscard]] std::uint64_t next_seq() const noexcept { return next_seq_; }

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

        if (msg_type == 'A' || msg_type == 'F') {
            if (msg_len < (msg_type == 'A' ? 36U : 40U)) {
                return DecodeResult{.status = DecodeStatus::MalformedPacket};
            }
            const std::uint16_t locate = read_be16(body + 1);
            const std::uint64_t exch_ts = read_be48(body + 5);
            const std::uint64_t order_ref = read_be64(body + 11);
            const std::uint8_t side = (static_cast<char>(body[19]) == 'S') ? 1U : 0U;
            const std::uint32_t shares = read_be32(body + 20);
            const std::int64_t price_ns = static_cast<std::int64_t>(read_be32(body + 32)) * 100'000LL;

            const bool tracked = track_order(order_ref, order_ref, price_ns, shares, side);
            auto env = make_equity_env(locate, seq, exch_ts, nic_ingest_ts_ns,
                                       order_ref, price_ns, shares, side, 0);
            if (!tracked) env.header.flags |= md::hotpath::kFlagStale;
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
            std::uint32_t remaining = 0;
            std::uint64_t canonical_ref = order_ref;
            if (!lookup_order(order_ref, price_ns, remaining, side, canonical_ref)) {
                return make_unknown_order_result(frame_bytes, seq);
            }
            if (exec_shares >= remaining) erase_order(order_ref);
            else update_order_size(order_ref, remaining - exec_shares);
            return DecodeResult{
                .status = DecodeStatus::Ok,
                .bytes_consumed = frame_bytes,
                .envelope = make_equity_env(locate, seq, exch_ts, nic_ingest_ts_ns,
                                            canonical_ref, price_ns, exec_shares, side, /*action=*/3),
            };
        }

        if (msg_type == 'C') {
            if (msg_len < 34) return DecodeResult{.status = DecodeStatus::MalformedPacket};
            const std::uint16_t locate = read_be16(body + 1);
            const std::uint64_t exch_ts = read_be48(body + 5);
            const std::uint64_t order_ref = read_be64(body + 11);
            const std::uint32_t exec_shares = read_be32(body + 19);
            const std::int64_t execution_price =
                static_cast<std::int64_t>(read_be32(body + 30)) * 100'000LL;
            std::int64_t order_price = 0;
            std::uint8_t side = 0;
            std::uint32_t remaining = 0;
            std::uint64_t canonical_ref = order_ref;
            if (!lookup_order(order_ref, order_price, remaining, side, canonical_ref)) {
                return make_unknown_order_result(frame_bytes, seq);
            }
            if (exec_shares >= remaining) erase_order(order_ref);
            else update_order_size(order_ref, remaining - exec_shares);
            return DecodeResult{
                .status = DecodeStatus::Ok,
                .bytes_consumed = frame_bytes,
                .envelope = make_equity_env(locate, seq, exch_ts, nic_ingest_ts_ns,
                                            canonical_ref, execution_price, exec_shares, side, /*action=*/3),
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
            std::uint32_t remaining = 0;
            std::uint64_t canonical_ref = order_ref;
            if (!lookup_order(order_ref, price_ns, remaining, side, canonical_ref)) {
                return make_unknown_order_result(frame_bytes, seq);
            }
            const std::uint32_t removed = (cancel_shares >= remaining) ? remaining : cancel_shares;
            if (cancel_shares >= remaining) erase_order(order_ref);
            else update_order_size(order_ref, remaining - cancel_shares);
            return DecodeResult{
                .status = DecodeStatus::Ok,
                .bytes_consumed = frame_bytes,
                .envelope = make_equity_env(locate, seq, exch_ts, nic_ingest_ts_ns,
                                            canonical_ref, price_ns, removed, side, /*action=*/2),
            };
        }

        if (msg_type == 'D') {
            if (msg_len < 19) return DecodeResult{.status = DecodeStatus::MalformedPacket};
            const std::uint16_t locate = read_be16(body + 1);
            const std::uint64_t exch_ts = read_be48(body + 5);
            const std::uint64_t order_ref = read_be64(body + 11);
            std::int64_t price_ns = 0;
            std::uint8_t side = 0;
            std::uint32_t remaining = 0;
            std::uint64_t canonical_ref = order_ref;
            if (!lookup_order(order_ref, price_ns, remaining, side, canonical_ref)) {
                return make_unknown_order_result(frame_bytes, seq);
            }
            erase_order(order_ref);
            return DecodeResult{.status = DecodeStatus::Ok,
                                .bytes_consumed = frame_bytes,
                                .envelope = make_equity_env(locate, seq, exch_ts, nic_ingest_ts_ns,
                                                            canonical_ref, price_ns, remaining, side, 2)};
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
            std::uint32_t old_size = 0;
            std::uint8_t side = 0;
            std::uint64_t canonical_ref = orig_ref;
            if (!lookup_order(orig_ref, old_px, old_size, side, canonical_ref)) {
                return make_unknown_order_result(frame_bytes, seq);
            }
            erase_order(orig_ref);
            const bool tracked = track_order(new_ref, canonical_ref, price_ns, shares, side);
            auto env = make_equity_env(locate, seq, exch_ts, nic_ingest_ts_ns,
                                       canonical_ref, price_ns, shares, side, /*action=*/1);
            env.header.msg_type = md::hotpath::MsgType::EquityL3Replace;
            env.set_payload(md::hotpath::EquityReplacePayload{
                .order_id = canonical_ref,
                .previous_price_ns = old_px,
                .previous_size = old_size,
                .previous_side = side,
                .price_ns = price_ns,
                .size = shares,
                .side = side,
            });
            if (!tracked) env.header.flags |= md::hotpath::kFlagStale;
            return DecodeResult{
                .status = DecodeStatus::Ok,
                .bytes_consumed = frame_bytes,
                .envelope = env,
                .order_table_full = !tracked,
            };
        }

        return DecodeResult{
            .status = DecodeStatus::UnsupportedMessage,
            .bytes_consumed = frame_bytes,
        };
    }

private:
    static constexpr std::size_t kTableCapacity = MaxActiveOrders * 2;
    static constexpr std::size_t kMaxProbe = (kTableCapacity < 32) ? kTableCapacity : 32;
    struct OrderSlot {
        std::uint64_t order_ref{0};
        std::uint64_t canonical_ref{0};
        std::int64_t price_ns{0};
        std::uint32_t remaining_size{0};
        std::uint8_t side{0};
        bool occupied{false};
        bool deleted{false};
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
                     std::uint64_t canonical_ref,
                     std::int64_t price_ns,
                     std::uint32_t size,
                     std::uint8_t side) noexcept {
        const auto idx = order_ref % kTableCapacity;
        for (std::size_t i = 0; i < kMaxProbe; ++i) {
            auto& existing = orders_[(idx + i) % kTableCapacity];
            if (!existing.occupied && !existing.deleted) break;
            if (existing.occupied && existing.order_ref == order_ref) {
                existing.canonical_ref = canonical_ref;
                existing.price_ns = price_ns;
                existing.remaining_size = size;
                existing.side = side;
                return true;
            }
        }
        if (active_orders_ >= MaxActiveOrders) {
            ++order_table_overflows_;
            return false;
        }
        std::size_t tombstone = kTableCapacity;
        for (std::size_t i = 0; i < kMaxProbe; ++i) {
            auto& s = orders_[(idx + i) % kTableCapacity];
            if (s.occupied && s.order_ref == order_ref) {
                tombstone = (idx + i) % kTableCapacity;
                break;
            }
            if (s.deleted && tombstone == kTableCapacity) tombstone = (idx + i) % kTableCapacity;
            if (!s.occupied && !s.deleted) {
                if (tombstone == kTableCapacity) tombstone = (idx + i) % kTableCapacity;
                auto& dest = orders_[tombstone];
                dest = OrderSlot{order_ref, canonical_ref, price_ns, size, side, true, false};
                ++active_orders_;
                return true;
            }
        }
        if (tombstone != kTableCapacity) {
            orders_[tombstone] = OrderSlot{order_ref, canonical_ref, price_ns, size, side, true, false};
            ++active_orders_;
            return true;
        }
        ++order_table_overflows_;
        return false;
    }

    bool lookup_order(std::uint64_t order_ref,
                      std::int64_t& out_px,
                      std::uint32_t& out_size,
                      std::uint8_t& out_side,
                      std::uint64_t& out_canonical_ref) const noexcept {
        const auto idx = order_ref % kTableCapacity;
        for (std::size_t i = 0; i < kMaxProbe; ++i) {
            const auto& s = orders_[(idx + i) % kTableCapacity];
            if (!s.occupied && !s.deleted) return false;
            if (s.occupied && s.order_ref == order_ref) {
                out_px = s.price_ns;
                out_size = s.remaining_size;
                out_side = s.side;
                out_canonical_ref = s.canonical_ref;
                return true;
            }
        }
        return false;
    }

    void update_order_size(std::uint64_t order_ref, std::uint32_t size) noexcept {
        const auto idx = order_ref % kTableCapacity;
        for (std::size_t i = 0; i < kMaxProbe; ++i) {
            auto& s = orders_[(idx + i) % kTableCapacity];
            if (!s.occupied && !s.deleted) return;
            if (s.occupied && s.order_ref == order_ref) {
                s.remaining_size = size;
                return;
            }
        }
    }

    void erase_order(std::uint64_t order_ref) noexcept {
        const auto idx = order_ref % kTableCapacity;
        for (std::size_t i = 0; i < kMaxProbe; ++i) {
            auto& s = orders_[(idx + i) % kTableCapacity];
            if (!s.occupied && !s.deleted) return;
            if (s.occupied && s.order_ref == order_ref) {
                s.occupied = false;
                s.deleted = true;
                if (active_orders_ > 0) --active_orders_;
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
        std::uint8_t action) noexcept {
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
        });
        return env;
    }

    std::uint32_t venue_id_;
    std::uint64_t next_seq_;
    std::array<OrderSlot, kTableCapacity> orders_{};
    std::uint64_t order_table_overflows_{0};
    std::uint64_t unknown_order_events_{0};
    std::size_t active_orders_{0};
};

}  // namespace md::adapters
