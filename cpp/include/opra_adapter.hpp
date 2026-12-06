#pragma once

#include "venue_adapter.hpp"

#include <cstddef>
#include <cstdint>

namespace md::adapters {

// Simplified OPRA-style Options Quote binary adapter (2-byte BE length-prefixed framing).
// Implements frozen IVenueProtocolAdapter without touching any core hot-path headers.
class OpraAdapter final : public IVenueProtocolAdapter {
public:
    explicit OpraAdapter(std::uint32_t venue_id = 3) noexcept : venue_id_(venue_id) {}

    [[nodiscard]] std::uint32_t venue_id() const noexcept override { return venue_id_; }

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
        const char category = static_cast<char>(body[0]);

        if (category == 'Q') {
            if (msg_len < 37) {
                return DecodeResult{.status = DecodeStatus::MalformedPacket};
            }
            const std::uint32_t sec_id = read_be32(body + 1);
            const std::uint64_t venue_seq = read_be64(body + 5);
            const std::uint64_t exch_ts = read_be64(body + 13);
            const auto bid_1e4 = static_cast<std::int32_t>(read_be32(body + 21));
            const auto ask_1e4 = static_cast<std::int32_t>(read_be32(body + 25));
            const std::uint32_t bid_sz = read_be32(body + 29);
            const std::uint32_t ask_sz = read_be32(body + 33);

            md::hotpath::CanonicalEnvelope env{};
            env.header.msg_type = md::hotpath::MsgType::OptionQuote;
            env.header.asset_class = md::hotpath::AssetClass::Option;
            env.header.instrument_id = sec_id;
            env.header.venue_seq = venue_seq;
            env.header.exchange_ts_ns = exch_ts;
            env.header.ingest_ts_ns = nic_ingest_ts_ns;
            env.set_payload(md::hotpath::OptionQuotePayload{
                .bid_price_ns = static_cast<std::int64_t>(bid_1e4) * 100'000LL,
                .ask_price_ns = static_cast<std::int64_t>(ask_1e4) * 100'000LL,
                .bid_size = bid_sz,
                .ask_size = ask_sz,
                .implied_vol_bps = 0,
                .delta_bps = 0,
            });
            return DecodeResult{
                .status = DecodeStatus::Ok,
                .bytes_consumed = frame_bytes,
                .envelope = env,
            };
        }

        return DecodeResult{
            .status = DecodeStatus::UnsupportedMessage,
            .bytes_consumed = frame_bytes,
        };
    }

private:
    std::uint32_t venue_id_;
};

}  // namespace md::adapters
