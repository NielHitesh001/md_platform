#pragma once

#include "archive_agent.hpp"
#include "marketdata_hotpath.hpp"
#include "marketdata_pipeline.hpp"

#include <algorithm>
#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <cstring>

namespace md::query {

struct HistoryQuery {
    std::uint64_t instrument_id{0};
    std::uint64_t from_ts_ns{0};
    std::uint64_t to_ts_ns{UINT64_MAX};
    std::size_t max_events{0};
};

enum class QuerySource : std::uint8_t {
    LatestValueCache = 0,
    HotTickStore = 1,
    DeepArchive = 2,
    MergedHotAndArchive = 3,
};

struct QueryResult {
    std::size_t count{0};
    QuerySource source{QuerySource::HotTickStore};
    bool truncated{false};
    bool archive_fallback_used{false};
};

// Interface sitting in front of the S3/Parquet deep archive for historical queries
// older than the hot NVMe-style store's retention window.
class IArchiveHistoryReader {
public:
    virtual ~IArchiveHistoryReader() = default;

    // Populates `out_buf[0..max_out)` with matching events in chronological order.
    // Returns the number of events written.
    [[nodiscard]] virtual std::size_t read_history(
        const HistoryQuery& query,
        md::hotpath::CanonicalEnvelope* out_buf,
        std::size_t max_out) noexcept = 0;
};

// Lock-free, single-writer / multi-reader NVMe-style hot tick store.
// Written exclusively by the background archival/persistence thread (never by
// real-time TickerPlantPartition writer threads). Zero dynamic allocation.
template <std::size_t Capacity>
class HotTickStore {
    static_assert(Capacity >= 2, "HotTickStore Capacity must be >= 2");

public:
    class AtomicEnvelope {
        static constexpr std::size_t kWordCount =
            (sizeof(md::hotpath::CanonicalEnvelope) + sizeof(std::uint64_t) - 1) /
            sizeof(std::uint64_t);

    public:
        void store(const md::hotpath::CanonicalEnvelope& env) noexcept {
            std::array<std::byte, kWordCount * sizeof(std::uint64_t)> bytes{};
            std::memcpy(bytes.data(), &env, sizeof(env));
            for (std::size_t i = 0; i < kWordCount; ++i) {
                std::uint64_t word = 0;
                std::memcpy(&word, bytes.data() + i * sizeof(word), sizeof(word));
                words_[i].store(word, std::memory_order_seq_cst);
            }
        }

        [[nodiscard]] md::hotpath::CanonicalEnvelope load() const noexcept {
            std::array<std::byte, kWordCount * sizeof(std::uint64_t)> bytes{};
            for (std::size_t i = 0; i < kWordCount; ++i) {
                const auto word = words_[i].load(std::memory_order_seq_cst);
                std::memcpy(bytes.data() + i * sizeof(word), &word, sizeof(word));
            }
            md::hotpath::CanonicalEnvelope env{};
            std::memcpy(&env, bytes.data(), sizeof(env));
            return env;
        }

    private:
        std::array<std::atomic<std::uint64_t>, kWordCount> words_{};
    };

    struct Slot {
        std::atomic<std::uint64_t> seq_lock{0};
        AtomicEnvelope env{};
    };

    // Single-writer append (called on background archival/NVMe writer thread).
    void append(const md::hotpath::CanonicalEnvelope& env) noexcept {
        const std::uint64_t pos = write_count_.load(std::memory_order_relaxed);
        auto& slot = slots_[pos % Capacity];

        const std::uint64_t s = slot.seq_lock.load(std::memory_order_relaxed);
        slot.seq_lock.store(s + 1, std::memory_order_seq_cst);  // Odd: write in progress.
        slot.env.store(env);
        slot.seq_lock.store(s + 2, std::memory_order_seq_cst);  // Even: consistent.

        if (oldest_ts_ns_.load(std::memory_order_relaxed) == 0 || pos < Capacity) {
            if (pos == 0) {
                oldest_ts_ns_.store(env.header.ingest_ts_ns, std::memory_order_release);
            }
        }
        if (pos >= Capacity) {
            // Approximate oldest retained timestamp after wraparound.
            const auto& oldest_slot = slots_[(pos + 1) % Capacity];
            oldest_ts_ns_.store(
                oldest_slot.env.load().header.ingest_ts_ns, std::memory_order_release);
        }

        write_count_.store(pos + 1, std::memory_order_release);
    }

    // Wait-free/optimistic-read range query into caller-provided buffer (chronological order).
    [[nodiscard]] std::size_t query_range(std::uint64_t instrument_id,
                                          std::uint64_t from_ts_ns,
                                          std::uint64_t to_ts_ns,
                                          md::hotpath::CanonicalEnvelope* out_buf,
                                          std::size_t max_out,
                                          bool& out_truncated) const noexcept {
        out_truncated = false;
        if (out_buf == nullptr || max_out == 0) return 0;

        const std::uint64_t head = write_count_.load(std::memory_order_acquire);
        const std::uint64_t start = (head > Capacity) ? (head - Capacity) : 0;

        std::size_t written = 0;
        for (std::uint64_t pos = start; pos < head; ++pos) {
            const auto& slot = slots_[pos % Capacity];
            md::hotpath::CanonicalEnvelope env{};
            bool stable = false;
            for (int attempt = 0; attempt < 4; ++attempt) {
                const auto s1 = slot.seq_lock.load(std::memory_order_seq_cst);
                if ((s1 & 1ULL) != 0ULL) continue;
                env = slot.env.load();
                const auto s2 = slot.seq_lock.load(std::memory_order_seq_cst);
                if (s1 == s2) {
                    stable = true;
                    break;
                }
            }
            if (!stable) continue;

            if (env.header.instrument_id == instrument_id &&
                env.header.ingest_ts_ns >= from_ts_ns &&
                env.header.ingest_ts_ns <= to_ts_ns) {
                if (written < max_out) {
                    out_buf[written++] = env;
                } else {
                    out_truncated = true;
                    break;
                }
            }
        }
        return written;
    }

    [[nodiscard]] std::uint64_t total_appended() const noexcept {
        return write_count_.load(std::memory_order_acquire);
    }

    [[nodiscard]] std::size_t retained_count() const noexcept {
        const auto total = write_count_.load(std::memory_order_acquire);
        return static_cast<std::size_t>(std::min<std::uint64_t>(total, Capacity));
    }

    [[nodiscard]] std::uint64_t oldest_retained_ts_ns() const noexcept {
        return oldest_ts_ns_.load(std::memory_order_acquire);
    }

private:
    std::array<Slot, Capacity> slots_{};
    std::atomic<std::uint64_t> write_count_{0};
    std::atomic<std::uint64_t> oldest_ts_ns_{0};
};

// ObjectSink wrapper that tees flushed archival segments into the local HotTickStore
// on the background archival thread before forwarding to the cold S3/object sink.
template <std::size_t HotStoreCap>
class HotStoreTeeSink final : public md::archive::IObjectSink {
public:
    HotStoreTeeSink(HotTickStore<HotStoreCap>& hot_store,
                    md::archive::IObjectSink& downstream_sink) noexcept
        : hot_store_(hot_store), downstream_(downstream_sink) {}

    bool put_segment(std::uint64_t segment_id,
                     const std::byte* data,
                     std::size_t size_bytes) noexcept override {
        if (!downstream_.put_segment(segment_id, data, size_bytes)) return false;
        const std::size_t count = size_bytes / sizeof(md::hotpath::CanonicalEnvelope);
        for (std::size_t i = 0; i < count; ++i) {
            md::hotpath::CanonicalEnvelope env{};
            std::memcpy(&env,
                        data + i * sizeof(md::hotpath::CanonicalEnvelope),
                        sizeof(md::hotpath::CanonicalEnvelope));
            hot_store_.append(env);
        }
        return true;
    }

private:
    HotTickStore<HotStoreCap>& hot_store_;
    md::archive::IObjectSink& downstream_;
};

// Unified off-hot-path Snapshot & Historical Query Service.
// - Serves L1/L2/L3 snapshots directly from the owning partition's LatestValueCache (seqlock).
// - Serves recent tick history from HotTickStore, transparently falling back to
//   IArchiveHistoryReader (S3/Parquet) when `from_ts_ns` predates the hot store window.
template <typename PlatformT, std::size_t HotStoreCap>
class SnapshotAndHistoryService {
public:
    SnapshotAndHistoryService(const PlatformT& platform,
                              const HotTickStore<HotStoreCap>& hot_store,
                              IArchiveHistoryReader* archive_reader = nullptr) noexcept
        : platform_(platform), hot_store_(hot_store), archive_reader_(archive_reader) {}

    [[nodiscard]] bool query_snapshot(
        std::uint64_t instrument_id,
        std::uint64_t venue_seq,
        md::hotpath::CanonicalEnvelope& out_env,
        md::hotpath::OrderBookL2<5>& out_book) const noexcept {
        return platform_.read_book_snapshot(instrument_id, venue_seq, out_env, out_book);
    }

    [[nodiscard]] QueryResult query_history(
        const HistoryQuery& query,
        md::hotpath::CanonicalEnvelope* out_buf,
        std::size_t buf_capacity) const noexcept {
        QueryResult res{};
        if (out_buf == nullptr || buf_capacity == 0) return res;

        const std::size_t limit =
            (query.max_events > 0) ? std::min(query.max_events, buf_capacity) : buf_capacity;

        const std::uint64_t hot_oldest = hot_store_.oldest_retained_ts_ns();
        const bool needs_deep_archive =
            (archive_reader_ != nullptr) &&
            (hot_store_.retained_count() == 0 || query.from_ts_ns < hot_oldest);

        std::size_t written = 0;
        if (needs_deep_archive) {
            const std::uint64_t archive_to =
                (hot_oldest > 0 && query.to_ts_ns >= hot_oldest) ? (hot_oldest - 1) : query.to_ts_ns;
            if (query.from_ts_ns <= archive_to) {
                written = archive_reader_->read_history(
                    HistoryQuery{
                        .instrument_id = query.instrument_id,
                        .from_ts_ns = query.from_ts_ns,
                        .to_ts_ns = archive_to,
                        .max_events = limit,
                    },
                    out_buf,
                    limit);
                res.archive_fallback_used = true;
            }
        }

        if (written < limit && hot_store_.retained_count() > 0) {
            bool hot_truncated = false;
            const std::uint64_t hot_from =
                (res.archive_fallback_used && hot_oldest > query.from_ts_ns)
                    ? hot_oldest
                    : query.from_ts_ns;
            const std::size_t hot_count = hot_store_.query_range(
                query.instrument_id,
                hot_from,
                query.to_ts_ns,
                out_buf + written,
                limit - written,
                hot_truncated);
            written += hot_count;
            res.truncated = hot_truncated;
            res.source = res.archive_fallback_used ? QuerySource::MergedHotAndArchive
                                                   : QuerySource::HotTickStore;
        } else if (res.archive_fallback_used) {
            res.source = QuerySource::DeepArchive;
            res.truncated = (written == limit);
        }

        res.count = written;
        return res;
    }

private:
    const PlatformT& platform_;
    const HotTickStore<HotStoreCap>& hot_store_;
    IArchiveHistoryReader* archive_reader_;
};

}  // namespace md::query
