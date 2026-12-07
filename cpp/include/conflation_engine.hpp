#pragma once

#include "marketdata_hotpath.hpp"

#include <array>
#include <cstddef>
#include <cstdint>

namespace md::dist {

// Edge-only Conflation Engine for Human / Terminal consumers (e.g., 50-100 ms intervals).
// Operates exclusively on a consumer-edge copy of the stream so M2M unconflated feeds
// are completely unaffected. Zero dynamic allocation.
template <std::size_t MaxInstruments>
class ConflationEngine {
public:
    struct Slot {
        std::uint64_t instrument_id{0};
        md::hotpath::CanonicalEnvelope latest{};
        std::uint64_t last_emit_ns{0};
        std::uint64_t coalesced_count{0};
        bool dirty{false};
        bool occupied{false};
    };

    explicit ConflationEngine(std::uint64_t interval_ns = 100'000'000ULL) noexcept
        : interval_ns_(interval_ns) {}

    void on_event(const md::hotpath::CanonicalEnvelope& env) noexcept {
        const auto idx = env.header.instrument_id % MaxInstruments;
        for (std::size_t i = 0; i < MaxInstruments; ++i) {
            auto& s = slots_[(idx + i) % MaxInstruments];
            if (!s.occupied || s.instrument_id == env.header.instrument_id) {
                if (s.occupied && env.header.venue_seq < s.latest.header.venue_seq) return;
                s.instrument_id = env.header.instrument_id;
                s.latest = env;
                s.dirty = true;
                s.occupied = true;
                ++s.coalesced_count;
                return;
            }
        }
    }

    template <typename EmitFn>
    std::size_t flush_due(std::uint64_t now_ns, EmitFn&& emit) noexcept {
        std::size_t emitted = 0;
        for (auto& s : slots_) {
            if (!s.occupied || !s.dirty) continue;
            if (s.last_emit_ns == 0 || (now_ns - s.last_emit_ns) >= interval_ns_) {
                emit(s.latest);
                s.last_emit_ns = now_ns;
                s.dirty = false;
                s.coalesced_count = 0;
                ++emitted;
            }
        }
        return emitted;
    }

    [[nodiscard]] std::uint64_t interval_ns() const noexcept { return interval_ns_; }

private:
    std::uint64_t interval_ns_;
    std::array<Slot, MaxInstruments> slots_{};
};

}  // namespace md::dist
