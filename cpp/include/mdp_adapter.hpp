#pragma once

#include "venue_adapter.hpp"

#include <cstddef>
#include <cstdint>

namespace md::adapters {

// CME MDP 3.0-style SBE binary adapter (little-endian, msg_size + template_id framing).
// Maps SBE Incremental Book and Option Quote templates into CanonicalEnvelope
// without dynamic allocation or touching core hot-path logic.
class Mdp3Adapter final : public IVenueProtocolAdapter {
public:
    static constexpr std::uint16_t kTemplateIncrementalBook = 46;
    static constexpr std::uint16_t kTemplateOptionQuote = 47;

    explicit Mdp3Adapter(std::uint32_t venue_id = 2) noexcept : venue_id_(venue_id) {}

    [[nodiscard]] std::uint32_t venue_id() const noexcept override { return venue_id_; }

    [[nodiscard]] DecodeResult decode_next(
        const std::byte* data,
        std::size_t len,
        std::uint64_t nic_ingest_ts_ns) noexcept override {
        if (len < 4) {
            return DecodeResult{.status = DecodeStatus::NeedMoreData};
        }
        const std::uint16_t msg_size = read_le16(data);
        const std::uint16_t template_id = read_le16(data + 2);
        if (msg_size < 4) {
            return DecodeResult{.status = DecodeStatus::MalformedPacket};
        }
        if (len < msg_size) {
            return DecodeResult{.status = DecodeStatus::NeedMoreData};
        }

        if (template_id == kTemplateIncrementalBook) {
            if (msg_size < 42) return DecodeResult{.status = DecodeStatus::MalformedPacket};
            md::hotpath::CanonicalEnvelope env{};
            env.header.msg_type = md::hotpath::MsgType::EquityL3;
            env.header.asset_class = md::hotpath::AssetClass::Equity;
            env.header.instrument_id = read_le64(data + 4);
            env.header.venue_seq = read_le64(data + 12);
            env.header.exchange_ts_ns = read_le64(data + 20);
            env.header.ingest_ts_ns = nic_ingest_ts_ns;
            env.set_payload(md::hotpath::EquityL3Payload{
                .order_id = env.header.venue_seq,
                .price_ns = read_le64_i64(data + 28),
                .size = read_le32(data + 36),
                .side = static_cast<std::uint8_t>(data[40]),
                .action = static_cast<std::uint8_t>(data[41]),
            });
            return DecodeResult{
                .status = DecodeStatus::Ok,
                .bytes_consumed = msg_size,
                .envelope = env,
            };
        }

        if (template_id == kTemplateOptionQuote) {
            if (msg_size < 60) return DecodeResult{.status = DecodeStatus::MalformedPacket};
            md::hotpath::CanonicalEnvelope env{};
            env.header.msg_type = md::hotpath::MsgType::OptionQuote;
            env.header.asset_class = md::hotpath::AssetClass::Option;
            env.header.instrument_id = read_le64(data + 4);
            env.header.venue_seq = read_le64(data + 12);
            env.header.exchange_ts_ns = read_le64(data + 20);
            env.header.ingest_ts_ns = nic_ingest_ts_ns;
            env.set_payload(md::hotpath::OptionQuotePayload{
                .bid_price_ns = read_le64_i64(data + 28),
                .ask_price_ns = read_le64_i64(data + 36),
                .bid_size = read_le32(data + 44),
                .ask_size = read_le32(data + 48),
                .implied_vol_bps = static_cast<std::int32_t>(read_le32(data + 52)),
                .delta_bps = static_cast<std::int32_t>(read_le32(data + 56)),
            });
            return DecodeResult{
                .status = DecodeStatus::Ok,
                .bytes_consumed = msg_size,
                .envelope = env,
            };
        }

        return DecodeResult{
            .status = DecodeStatus::UnsupportedMessage,
            .bytes_consumed = msg_size,
        };
    }

private:
    std::uint32_t venue_id_;
};

}  // namespace md::adapters
