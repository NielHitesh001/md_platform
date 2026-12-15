#pragma once

#include "archive_agent.hpp"
#include "extension_points.hpp"
#include "marketdata_hotpath.hpp"

#include <array>
#include <cstddef>
#include <cstdint>

namespace md::extensions {

struct Rts25AuditStats {
    std::uint64_t total_records{0};
    std::uint64_t clock_drift_violations{0};
    std::uint64_t stale_events{0};
    std::uint64_t recovered_events{0};
    std::uint64_t max_observed_skew_ns{0};
};

// Non-compliance-grade proof-of-concept audit hook. The runtime currently
// carries exchange and CLOCK_MONOTONIC timestamps without a verified PTP
// mapping; clock_drift_violations/max_observed_skew_ns are diagnostic only and
// must not be used to claim RTS 25 or CAT clock compliance.
// Zero dynamic allocation, strictly off the real-time path.
template <std::size_t MaxLedgerEntries = 1024>
class Rts25ClockAuditHook final : public IRegulatoryAuditHook {
public:
    explicit Rts25ClockAuditHook(std::uint64_t max_allowed_skew_ns = 100'000ULL) noexcept
        : max_allowed_skew_ns_(max_allowed_skew_ns) {}

    void record_audit_event(const RegulatoryAuditRecord& rec) noexcept override {
        ++stats_.total_records;
        if (rec.exchange_ts_ns != 0) {
            const std::uint64_t skew = (rec.nic_ingest_ts_ns >= rec.exchange_ts_ns)
                                           ? (rec.nic_ingest_ts_ns - rec.exchange_ts_ns)
                                           : (rec.exchange_ts_ns - rec.nic_ingest_ts_ns);
            if (skew > stats_.max_observed_skew_ns) {
                stats_.max_observed_skew_ns = skew;
            }
            if (skew > max_allowed_skew_ns_) {
                ++stats_.clock_drift_violations;
            }
        }
        if ((rec.flags & md::hotpath::kFlagStale) != 0) {
            ++stats_.stale_events;
        }
        if ((rec.flags & md::hotpath::kFlagRecovered) != 0) {
            ++stats_.recovered_events;
        }
        ledger_[write_idx_ % MaxLedgerEntries] = rec;
        ++write_idx_;
    }

    [[nodiscard]] const Rts25AuditStats& stats() const noexcept { return stats_; }
    [[nodiscard]] const RegulatoryAuditRecord& entry(std::size_t idx) const noexcept {
        return ledger_[idx % MaxLedgerEntries];
    }

private:
    std::uint64_t max_allowed_skew_ns_;
    Rts25AuditStats stats_{};
    std::array<RegulatoryAuditRecord, MaxLedgerEntries> ledger_{};
    std::size_t write_idx_{0};
};

// Cold-path IObjectSink decorator that tees archival segments to IRegulatoryAuditHook
// exclusively on the BackgroundUploadAgent thread, leaving the hot path untouched.
class AuditingObjectSink final : public md::archive::IObjectSink {
public:
    AuditingObjectSink(md::archive::IObjectSink& downstream,
                       IRegulatoryAuditHook& audit_hook) noexcept
        : downstream_(downstream), audit_hook_(audit_hook) {}

    bool put_segment(std::uint64_t segment_id,
                     const std::byte* data,
                     std::size_t size_bytes) noexcept override {
        if (!downstream_.put_segment(segment_id, data, size_bytes)) return false;
        if (data != nullptr && size_bytes >= sizeof(md::hotpath::CanonicalEnvelope)) {
            const auto* envs = reinterpret_cast<const md::hotpath::CanonicalEnvelope*>(data);
            const std::size_t count = size_bytes / sizeof(md::hotpath::CanonicalEnvelope);
            for (std::size_t i = 0; i < count; ++i) {
                const auto& h = envs[i].header;
                audit_hook_.record_audit_event(RegulatoryAuditRecord{
                    .instrument_id = h.instrument_id,
                    .venue_seq = h.venue_seq,
                    .exchange_ts_ns = h.exchange_ts_ns,
                    .nic_ingest_ts_ns = h.ingest_ts_ns,
                    .flags = h.flags,
                });
            }
        }
        return true;
    }

private:
    md::archive::IObjectSink& downstream_;
    IRegulatoryAuditHook& audit_hook_;
};

}  // namespace md::extensions
