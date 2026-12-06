#pragma once

#include "distribution_transport.hpp"
#include "marketdata_hotpath.hpp"
#include "query_path.hpp"

#include <cstddef>
#include <cstdint>

namespace md::extensions {

// 1. Deeper Order-Book Models (e.g., full L3 order-by-order queue position, implied spreads).
// Designed to run in a dedicated analytics/strategy consumer or an extended partition cache
// without modifying the core fixed-depth OrderBookL2 hot path.
class IDeepOrderBookModel {
public:
    virtual ~IDeepOrderBookModel() = default;
    virtual void on_canonical_event(const md::hotpath::CanonicalEnvelope& env) noexcept = 0;
    [[nodiscard]] virtual std::uint64_t tracked_order_count() const noexcept = 0;
};

// 2. Multi-Host Distribution / Cross-DC Replication.
// Sits downstream of DistributionGateway / DistributionFanoutBus to replicate
// unconflated streams across hosts or availability zones with sequence continuity.
struct ReplicationCursor {
    std::uint32_t source_host_id{0};
    std::uint64_t last_replicated_partition_seq{0};
    std::uint64_t last_replicated_venue_seq{0};
};

class IMultiHostReplicationLink {
public:
    virtual ~IMultiHostReplicationLink() = default;
    [[nodiscard]] virtual md::dist::PublishStatus replicate(
        const md::hotpath::CanonicalEnvelope& env) noexcept = 0;
    [[nodiscard]] virtual ReplicationCursor cursor() const noexcept = 0;
};

// 3. Cloud Query Acceleration (e.g., S3 Select, Parquet/DuckDB/Arrow predicate pushdown).
// Extends IArchiveHistoryReader with partition pruning & scan telemetry on the cold query path.
struct CloudScanStats {
    std::uint64_t segments_scanned{0};
    std::uint64_t segments_pruned{0};
    std::uint64_t bytes_read{0};
};

class ICloudQueryAccelerator : public md::query::IArchiveHistoryReader {
public:
    ~ICloudQueryAccelerator() override = default;
    [[nodiscard]] virtual CloudScanStats last_scan_stats() const noexcept = 0;
};

// 4. Regulatory Reporting Hooks (e.g., CAT, MiFID II RTS 25 clock-sync audit).
// Invoked strictly from the background archival or post-trade compliance path, never on the hot path.
struct RegulatoryAuditRecord {
    std::uint64_t instrument_id{0};
    std::uint64_t venue_seq{0};
    std::uint64_t exchange_ts_ns{0};
    std::uint64_t nic_ingest_ts_ns{0};
    std::uint8_t flags{0};
};

class IRegulatoryAuditHook {
public:
    virtual ~IRegulatoryAuditHook() = default;
    virtual void record_audit_event(const RegulatoryAuditRecord& rec) noexcept = 0;
};

}  // namespace md::extensions
