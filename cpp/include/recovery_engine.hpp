#pragma once

#include "marketdata_hotpath.hpp"

#include <array>
#include <cstddef>
#include <cstdint>

namespace md::recovery {

struct ReplayRequest {
    std::uint32_t venue_id{0};
    std::uint64_t instrument_id{0};
    std::uint64_t from_seq{0};
    std::uint64_t to_seq{0};
};

// Out-of-band TCP replay / snapshot+delta recovery interface (runs off the hot path).
class IReplayClient {
public:
    virtual ~IReplayClient() = default;
    virtual bool request_replay(const ReplayRequest& req) noexcept = 0;
};

// Fixed-capacity per-instrument stale/recovery state tracker (zero dynamic allocation).
template <std::size_t MaxInstruments>
class InstrumentRecoveryTracker {
public:
    struct State {
        std::uint64_t instrument_id{0};
        std::uint64_t gap_from_seq{0};
        std::uint64_t gap_to_seq{0};
        bool stale{false};
        bool occupied{false};
    };

    void mark_stale(std::uint64_t instrument_id,
                    std::uint64_t from_seq,
                    std::uint64_t to_seq) noexcept {
        const auto idx = instrument_id % MaxInstruments;
        for (std::size_t i = 0; i < MaxInstruments; ++i) {
            auto& s = states_[(idx + i) % MaxInstruments];
            if (!s.occupied || s.instrument_id == instrument_id) {
                s.instrument_id = instrument_id;
                s.gap_from_seq = from_seq;
                s.gap_to_seq = to_seq;
                s.stale = true;
                s.occupied = true;
                return;
            }
        }
    }

    void clear_stale(std::uint64_t instrument_id) noexcept {
        const auto idx = instrument_id % MaxInstruments;
        for (std::size_t i = 0; i < MaxInstruments; ++i) {
            auto& s = states_[(idx + i) % MaxInstruments];
            if (!s.occupied) return;
            if (s.instrument_id == instrument_id) {
                s.stale = false;
                s.gap_from_seq = 0;
                s.gap_to_seq = 0;
                return;
            }
        }
    }

    [[nodiscard]] bool is_stale(std::uint64_t instrument_id) const noexcept {
        const auto idx = instrument_id % MaxInstruments;
        for (std::size_t i = 0; i < MaxInstruments; ++i) {
            const auto& s = states_[(idx + i) % MaxInstruments];
            if (!s.occupied) return false;
            if (s.instrument_id == instrument_id) return s.stale;
        }
        return false;
    }

private:
    std::array<State, MaxInstruments> states_{};
};

[[nodiscard]] inline md::hotpath::CanonicalEnvelope make_gap_notice(
    std::uint64_t instrument_id,
    std::uint32_t venue_id,
    std::uint64_t expected_seq,
    std::uint64_t received_seq,
    std::uint64_t ingest_ts_ns) noexcept {
    md::hotpath::CanonicalEnvelope env{};
    env.header.msg_type = md::hotpath::MsgType::GapNotice;
    env.header.asset_class = md::hotpath::AssetClass::System;
    env.header.flags = md::hotpath::kFlagStale;
    env.header.instrument_id = instrument_id;
    env.header.venue_seq = received_seq;
    env.header.ingest_ts_ns = ingest_ts_ns;
    env.set_payload(md::hotpath::GapNoticePayload{
        .expected_seq = expected_seq,
        .received_seq = received_seq,
        .venue_id = venue_id,
        .reserved = 0,
    });
    return env;
}

}  // namespace md::recovery
