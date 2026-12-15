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
        std::atomic<std::uint64_t> instrument_id{0};
        std::atomic<std::uint64_t> gap_from_seq{0};
        std::atomic<std::uint64_t> gap_to_seq{0};
        std::atomic<bool> stale{false};
        std::atomic<bool> recovery_pending{false};
        std::atomic<bool> occupied{false};
    };

    void mark_venue_stale(std::uint64_t from_seq, std::uint64_t to_seq) noexcept {
        venue_gap_from_seq_.store(from_seq, std::memory_order_relaxed);
        venue_gap_to_seq_.store(to_seq, std::memory_order_relaxed);
        venue_recovery_pending_.store(false, std::memory_order_relaxed);
        venue_stale_.store(true, std::memory_order_release);
    }

    void mark_stale(std::uint64_t instrument_id,
                    std::uint64_t from_seq,
                    std::uint64_t to_seq) noexcept {
        const auto idx = instrument_id % MaxInstruments;
        for (std::size_t i = 0; i < MaxInstruments; ++i) {
            auto& s = states_[(idx + i) % MaxInstruments];
            if (!s.occupied.load(std::memory_order_acquire) ||
                s.instrument_id.load(std::memory_order_relaxed) == instrument_id) {
                s.instrument_id.store(instrument_id, std::memory_order_relaxed);
                s.gap_from_seq.store(from_seq, std::memory_order_relaxed);
                s.gap_to_seq.store(to_seq, std::memory_order_relaxed);
                s.stale.store(true, std::memory_order_release);
                s.recovery_pending.store(false, std::memory_order_release);
                s.occupied.store(true, std::memory_order_release);
                return;
            }
        }
        stale_table_overflows_.fetch_add(1, std::memory_order_relaxed);
    }

    [[nodiscard]] std::uint64_t stale_table_overflows() const noexcept {
        return stale_table_overflows_.load(std::memory_order_relaxed);
    }

    void clear_stale(std::uint64_t instrument_id) noexcept {
        const auto idx = instrument_id % MaxInstruments;
        for (std::size_t i = 0; i < MaxInstruments; ++i) {
            auto& s = states_[(idx + i) % MaxInstruments];
            if (!s.occupied.load(std::memory_order_acquire)) return;
            if (s.instrument_id.load(std::memory_order_relaxed) == instrument_id) {
                s.stale.store(false, std::memory_order_release);
                s.recovery_pending.store(false, std::memory_order_release);
                s.gap_from_seq.store(0, std::memory_order_relaxed);
                s.gap_to_seq.store(0, std::memory_order_relaxed);
                return;
            }
        }
    }

    [[nodiscard]] bool can_clear_stale(std::uint64_t instrument_id,
                                       std::uint64_t recovered_through_seq) const noexcept {
        if (venue_stale_.load(std::memory_order_acquire) &&
            recovered_through_seq < venue_gap_to_seq_.load(std::memory_order_acquire)) {
            return false;
        }
        const auto idx = instrument_id % MaxInstruments;
        for (std::size_t i = 0; i < MaxInstruments; ++i) {
            const auto& s = states_[(idx + i) % MaxInstruments];
            if (!s.occupied.load(std::memory_order_acquire)) return true;
            if (s.instrument_id.load(std::memory_order_relaxed) == instrument_id) {
                return !s.stale.load(std::memory_order_acquire) ||
                       recovered_through_seq >= s.gap_to_seq.load(std::memory_order_acquire);
            }
        }
        return true;
    }

    [[nodiscard]] bool clear_stale(std::uint64_t instrument_id,
                                   std::uint64_t recovered_through_seq) noexcept {
        if (venue_stale_.load(std::memory_order_acquire)) {
            if (recovered_through_seq < venue_gap_to_seq_.load(std::memory_order_acquire)) {
                venue_recovery_pending_.store(false, std::memory_order_release);
                return false;
            }
            venue_stale_.store(false, std::memory_order_release);
            venue_recovery_pending_.store(false, std::memory_order_release);
        }
        const auto idx = instrument_id % MaxInstruments;
        for (std::size_t i = 0; i < MaxInstruments; ++i) {
            auto& s = states_[(idx + i) % MaxInstruments];
            if (!s.occupied.load(std::memory_order_acquire)) return true;
            if (s.instrument_id.load(std::memory_order_relaxed) == instrument_id) {
                if (!s.stale.load(std::memory_order_acquire)) return true;
                if (recovered_through_seq < s.gap_to_seq.load(std::memory_order_acquire)) {
                    s.recovery_pending.store(false, std::memory_order_release);
                    return false;
                }
                s.stale.store(false, std::memory_order_release);
                s.recovery_pending.store(false, std::memory_order_release);
                s.gap_from_seq.store(0, std::memory_order_relaxed);
                s.gap_to_seq.store(0, std::memory_order_relaxed);
                return true;
            }
        }
        return true;
    }

    [[nodiscard]] bool try_mark_recovery_pending(std::uint64_t instrument_id) noexcept {
        if (venue_stale_.load(std::memory_order_acquire)) {
            bool expected = false;
            return venue_recovery_pending_.compare_exchange_strong(
                expected, true, std::memory_order_acq_rel, std::memory_order_relaxed);
        }
        const auto idx = instrument_id % MaxInstruments;
        for (std::size_t i = 0; i < MaxInstruments; ++i) {
            auto& s = states_[(idx + i) % MaxInstruments];
            if (!s.occupied.load(std::memory_order_acquire)) return false;
            if (s.instrument_id.load(std::memory_order_relaxed) == instrument_id) {
                if (!s.stale.load(std::memory_order_acquire)) return false;
                bool expected = false;
                return s.recovery_pending.compare_exchange_strong(
                    expected, true, std::memory_order_acq_rel, std::memory_order_relaxed);
            }
        }
        return false;
    }

    void cancel_recovery_pending(std::uint64_t instrument_id) noexcept {
        const auto idx = instrument_id % MaxInstruments;
        for (std::size_t i = 0; i < MaxInstruments; ++i) {
            auto& s = states_[(idx + i) % MaxInstruments];
            if (!s.occupied.load(std::memory_order_acquire)) return;
            if (s.instrument_id.load(std::memory_order_relaxed) == instrument_id) {
                s.recovery_pending.store(false, std::memory_order_release);
                return;
            }
        }
    }

    [[nodiscard]] bool is_stale(std::uint64_t instrument_id) const noexcept {
        if (venue_stale_.load(std::memory_order_acquire)) return true;
        const auto idx = instrument_id % MaxInstruments;
        for (std::size_t i = 0; i < MaxInstruments; ++i) {
            const auto& s = states_[(idx + i) % MaxInstruments];
            if (!s.occupied.load(std::memory_order_acquire)) return false;
            if (s.instrument_id.load(std::memory_order_relaxed) == instrument_id) {
                return s.stale.load(std::memory_order_acquire);
            }
        }
        return false;
    }

    [[nodiscard]] std::uint64_t stale_count() const noexcept {
        if (venue_stale_.load(std::memory_order_acquire)) return 1;
        std::uint64_t count = 0;
        for (const auto& state : states_) {
            if (state.occupied.load(std::memory_order_acquire) &&
                state.stale.load(std::memory_order_acquire)) {
                ++count;
            }
        }
        return count;
    }

private:
    std::array<State, MaxInstruments> states_{};
    std::atomic<bool> venue_stale_{false};
    std::atomic<std::uint64_t> venue_gap_from_seq_{0};
    std::atomic<std::uint64_t> venue_gap_to_seq_{0};
    std::atomic<bool> venue_recovery_pending_{false};
    std::atomic<std::uint64_t> stale_table_overflows_{0};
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
