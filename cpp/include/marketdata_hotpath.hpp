#pragma once

#include <atomic>
#include <array>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <optional>
#include <type_traits>

namespace md::hotpath {

inline constexpr std::size_t kCacheLineSize = 64;
inline constexpr std::uint16_t kCanonicalMagic = 0x4D44;  // "MD"
inline constexpr std::uint8_t kSchemaVersionV1 = 1;

enum class AssetClass : std::uint8_t {
    Equity = 1,
    Option = 2,
    FixedIncome = 3,
    System = 255,
};

enum class MsgType : std::uint8_t {
    EquityL3 = 1,
    OptionQuote = 2,
    FixedIncomeQuote = 3,
    EquityL3Replace = 4,
    GapNotice = 250,
    StaleNotice = 251,
};

enum MsgFlags : std::uint8_t {
    kFlagNone = 0,
    kFlagLineA = 1 << 0,
    kFlagLineB = 1 << 1,
    kFlagRecovered = 1 << 2,
    kFlagStale = 1 << 3,
    kFlagSnapshot = 1 << 4,
};

// Fixed 48-byte canonical header, naturally aligned, trivially copyable for zero-copy IPC/rings.
struct alignas(8) CanonicalHeader {
    std::uint16_t magic{kCanonicalMagic};
    std::uint8_t schema_version{kSchemaVersionV1};
    MsgType msg_type{MsgType::EquityL3};
    AssetClass asset_class{AssetClass::Equity};
    std::uint8_t flags{kFlagNone};
    std::uint16_t payload_len{0};

    std::uint64_t instrument_id{0};
    std::uint64_t venue_seq{0};
    std::uint64_t partition_seq{0};
    std::uint64_t exchange_ts_ns{0};  // PTP exchange timestamp
    std::uint64_t ingest_ts_ns{0};    // PTP NIC hardware ingress timestamp
};
static_assert(sizeof(CanonicalHeader) == 48);
static_assert(std::is_trivially_copyable_v<CanonicalHeader>);

// Non-homogeneous asset-class payloads (fixed-point prices in 1e-9 units to avoid float drift).
struct alignas(8) EquityL3Payload {
    std::uint64_t order_id{0};
    std::int64_t price_ns{0};
    std::uint32_t size{0};
    std::uint8_t side{0};    // 0 = Bid, 1 = Ask
    std::uint8_t action{0};  // 0 = Add, 1 = Modify, 2 = Cancel, 3 = Execute
    std::uint16_t reserved{0};
};

struct alignas(8) EquityReplacePayload {
    std::uint64_t order_id{0};
    std::int64_t previous_price_ns{0};
    std::uint32_t previous_size{0};
    std::uint8_t previous_side{0};
    std::array<std::uint8_t, 3> padding{};
    std::int64_t price_ns{0};
    std::uint32_t size{0};
    std::uint8_t side{0};
    std::array<std::uint8_t, 3> tail_padding{};
};

struct alignas(8) OptionQuotePayload {
    std::int64_t bid_price_ns{0};
    std::int64_t ask_price_ns{0};
    std::uint32_t bid_size{0};
    std::uint32_t ask_size{0};
    std::int32_t implied_vol_bps{0};
    std::int32_t delta_bps{0};
};

struct alignas(8) FixedIncomeQuotePayload {
    std::int64_t bid_price_ns{0};
    std::int64_t ask_price_ns{0};
    std::int32_t bid_yield_bps{0};
    std::int32_t ask_yield_bps{0};
    std::uint64_t notional{0};
};

struct alignas(8) GapNoticePayload {
    std::uint64_t expected_seq{0};
    std::uint64_t received_seq{0};
    std::uint32_t venue_id{0};
    std::uint32_t reserved{0};
};

// Fixed-size envelope stored in SPSC rings (zero dynamic allocation).
struct alignas(kCacheLineSize) CanonicalEnvelope {
    CanonicalHeader header{};
    std::array<std::byte, 64> payload{};

    template <typename T>
    void set_payload(const T& p) noexcept {
        static_assert(std::is_trivially_copyable_v<T>);
        static_assert(sizeof(T) <= 64);
        header.payload_len = static_cast<std::uint16_t>(sizeof(T));
        std::memcpy(payload.data(), &p, sizeof(T));
    }

    template <typename T>
    [[nodiscard]] T get_payload() const noexcept {
        static_assert(std::is_trivially_copyable_v<T>);
        static_assert(sizeof(T) <= 64);
        T out{};
        std::memcpy(&out, payload.data(), sizeof(T));
        return out;
    }
};
static_assert(std::is_trivially_copyable_v<CanonicalEnvelope>);

// Lock-free Single-Producer Single-Consumer (SPSC) Ring Buffer.
// Uses cache-line padding and cached shadow indices to avoid false sharing and MESI thrashing.
template <typename T, std::size_t Capacity>
class SpscRingBuffer {
    static_assert((Capacity & (Capacity - 1)) == 0, "Capacity must be a power of 2");
    static_assert(std::is_trivially_copyable_v<T>, "T must be trivially copyable");

public:
    bool try_push(const T& item) noexcept {
        const auto head = head_.load(std::memory_order_relaxed);
        const auto next = (head + 1) & kMask;
        if (next == cached_tail_) [[unlikely]] {
            cached_tail_ = tail_.load(std::memory_order_acquire);
            if (next == cached_tail_) [[unlikely]] {
                return false;  // Full
            }
        }
        buffer_[head] = item;
        head_.store(next, std::memory_order_release);
        return true;
    }

    bool try_pop(T& out) noexcept {
        const auto tail = tail_.load(std::memory_order_relaxed);
        if (tail == cached_head_) [[unlikely]] {
            cached_head_ = head_.load(std::memory_order_acquire);
            if (tail == cached_head_) [[unlikely]] {
                return false;  // Empty
            }
        }
        out = buffer_[tail];
        tail_.store((tail + 1) & kMask, std::memory_order_release);
        return true;
    }

    [[nodiscard]] bool empty() const noexcept {
        return head_.load(std::memory_order_acquire) == tail_.load(std::memory_order_acquire);
    }

    [[nodiscard]] static constexpr std::size_t capacity() noexcept { return Capacity - 1; }

    [[nodiscard]] std::size_t size_approx() const noexcept {
        const auto h = head_.load(std::memory_order_acquire);
        const auto t = tail_.load(std::memory_order_acquire);
        return (h - t) & kMask;
    }

    [[nodiscard]] double fill_ratio() const noexcept {
        return static_cast<double>(size_approx()) / static_cast<double>(Capacity - 1);
    }

private:
    static constexpr std::size_t kMask = Capacity - 1;

    alignas(kCacheLineSize) std::atomic<std::size_t> head_{0};
    alignas(kCacheLineSize) std::size_t cached_tail_{0};

    alignas(kCacheLineSize) std::atomic<std::size_t> tail_{0};
    alignas(kCacheLineSize) std::size_t cached_head_{0};

    alignas(kCacheLineSize) std::array<T, Capacity> buffer_{};
};

// Feed Handler A/B Arbitrator:
// First valid packet for a venue_seq wins; duplicates are discarded; gaps emit explicit GapNotice.
enum class ArbResult : std::uint8_t {
    Accepted = 0,
    DuplicateDiscarded = 1,
    GapDetected = 2,
};

class ABArbitrator {
public:
    explicit ABArbitrator(std::uint64_t initial_seq = 1) noexcept : next_seq_(initial_seq) {}

    void reset(std::uint64_t initial_seq) noexcept {
        next_seq_ = initial_seq;
        gaps_detected_ = 0;
        duplicates_discarded_ = 0;
        line_a_wins_ = 0;
        line_b_wins_ = 0;
    }

    void accept_expected(std::uint64_t venue_seq, std::uint8_t line_flag) noexcept {
        next_seq_ = venue_seq + 1;
        if (line_flag & kFlagLineA) ++line_a_wins_;
        if (line_flag & kFlagLineB) ++line_b_wins_;
    }

    [[nodiscard]] ArbResult on_packet(std::uint64_t venue_seq, std::uint8_t line_flag) noexcept {
        if (venue_seq < next_seq_) {
            ++duplicates_discarded_;
            return ArbResult::DuplicateDiscarded;
        }
        if (venue_seq == next_seq_) {
            ++next_seq_;
            if (line_flag & kFlagLineA) ++line_a_wins_;
            if (line_flag & kFlagLineB) ++line_b_wins_;
            return ArbResult::Accepted;
        }
        // venue_seq > next_seq_: gap detected, advance next_seq_ and signal recovery needed
        ++gaps_detected_;
        next_seq_ = venue_seq + 1;
        return ArbResult::GapDetected;
    }

    [[nodiscard]] std::uint64_t next_expected_seq() const noexcept { return next_seq_; }
    [[nodiscard]] std::uint64_t gaps_detected() const noexcept { return gaps_detected_; }
    [[nodiscard]] std::uint64_t duplicates_discarded() const noexcept { return duplicates_discarded_; }
    [[nodiscard]] std::uint64_t line_a_wins() const noexcept { return line_a_wins_; }
    [[nodiscard]] std::uint64_t line_b_wins() const noexcept { return line_b_wins_; }

private:
    std::uint64_t next_seq_;
    std::uint64_t gaps_detected_{0};
    std::uint64_t duplicates_discarded_{0};
    std::uint64_t line_a_wins_{0};
    std::uint64_t line_b_wins_{0};
};

// Deterministic instrument_id -> partition mapping ("Go Wide").
[[nodiscard]] inline std::size_t route_partition(std::uint64_t instrument_id,
                                                 std::size_t num_partitions) noexcept {
    // Fibonacci / Murmur-style 64-bit mix to avoid clustering on sequential IDs.
    std::uint64_t x = instrument_id;
    x ^= x >> 33;
    x *= 0xff51afd7ed558ccdULL;
    x ^= x >> 33;
    return static_cast<std::size_t>(x % num_partitions);
}

// Fixed-size L2/L3 price-level ladder for zero-allocation book maintenance.
struct alignas(8) PriceLevel {
    std::int64_t price_ns{0};
    std::uint64_t size{0};
    std::uint32_t order_count{0};
    std::uint32_t reserved{0};
};
static_assert(std::is_trivially_copyable_v<PriceLevel>);

template <std::size_t DepthLevels = 5>
struct OrderBookL2 {
    static_assert(DepthLevels > 0 && DepthLevels <= 32, "DepthLevels must be in [1, 32]");

    std::array<PriceLevel, DepthLevels> bids{};
    std::array<PriceLevel, DepthLevels> asks{};
    std::uint8_t bid_levels{0};
    std::uint8_t ask_levels{0};

    void apply_equity_l3(const EquityL3Payload& p) noexcept {
        if (p.side == 0) {
            apply_side(bids, bid_levels, p, /*descending=*/true);
        } else {
            apply_side(asks, ask_levels, p, /*descending=*/false);
        }
    }

    void apply_equity_replace(const EquityReplacePayload& p) noexcept {
        EquityL3Payload remove{};
        remove.price_ns = p.previous_price_ns;
        remove.size = p.previous_size;
        remove.side = p.previous_side;
        remove.action = 2;
        if (remove.side == 0) apply_side(bids, bid_levels, remove, true);
        else apply_side(asks, ask_levels, remove, false);
        EquityL3Payload add{};
        add.order_id = p.order_id;
        add.price_ns = p.price_ns;
        add.size = p.size;
        add.side = p.side;
        if (add.side == 0) apply_side(bids, bid_levels, add, true);
        else apply_side(asks, ask_levels, add, false);
    }

    void clear() noexcept {
        bids = {};
        asks = {};
        bid_levels = 0;
        ask_levels = 0;
    }

    void apply_top_of_book(std::int64_t bid_px,
                           std::uint32_t bid_sz,
                           std::int64_t ask_px,
                           std::uint32_t ask_sz) noexcept {
        if (bid_sz > 0) {
            bids[0] = PriceLevel{.price_ns = bid_px, .size = bid_sz, .order_count = 1};
            if (bid_levels == 0) bid_levels = 1;
        } else {
            bids = {};
            bid_levels = 0;
        }
        if (ask_sz > 0) {
            asks[0] = PriceLevel{.price_ns = ask_px, .size = ask_sz, .order_count = 1};
            if (ask_levels == 0) ask_levels = 1;
        } else {
            asks = {};
            ask_levels = 0;
        }
    }

private:
    static void apply_side(std::array<PriceLevel, DepthLevels>& levels,
                           std::uint8_t& count,
                           const EquityL3Payload& p,
                           bool descending) noexcept {
        // Find existing price level.
        std::size_t pos = count;
        for (std::size_t i = 0; i < count; ++i) {
            if (levels[i].price_ns == p.price_ns) {
                pos = i;
                break;
            }
        }

        if (p.action == 0) {  // Add
            if (pos < count) {
                levels[pos].size += p.size;
                ++levels[pos].order_count;
                return;
            }
            // Insert into sorted position.
            std::size_t insert_at = count;
            for (std::size_t i = 0; i < count; ++i) {
                const bool better =
                    descending ? (p.price_ns > levels[i].price_ns) : (p.price_ns < levels[i].price_ns);
                if (better) {
                    insert_at = i;
                    break;
                }
            }
            if (insert_at >= DepthLevels) return;  // Deeper than tracked L2 depth.
            const std::size_t limit =
                (count < DepthLevels) ? static_cast<std::size_t>(count) : (DepthLevels - 1);
            for (std::size_t i = limit; i > insert_at; --i) {
                levels[i] = levels[i - 1];
            }
            levels[insert_at] = PriceLevel{.price_ns = p.price_ns, .size = p.size, .order_count = 1};
            if (count < DepthLevels) ++count;
        } else if (p.action == 1) {  // Modify
            if (pos < count) {
                levels[pos].size = p.size;
                if (p.size == 0) {
                    remove_at(levels, count, pos);
                }
            }
        } else if (p.action == 2 || p.action == 3) {  // Cancel or Execute
            if (pos < count) {
                if (levels[pos].size <= p.size) {
                    remove_at(levels, count, pos);
                } else {
                    levels[pos].size -= p.size;
                    if (p.action == 2 && levels[pos].order_count > 0) {
                        --levels[pos].order_count;
                    }
                }
            }
        }
    }

    static void remove_at(std::array<PriceLevel, DepthLevels>& levels,
                          std::uint8_t& count,
                          std::size_t pos) noexcept {
        for (std::size_t i = pos; i + 1 < count; ++i) {
            levels[i] = levels[i + 1];
        }
        if (count > 0) {
            --count;
            levels[count] = PriceLevel{};
        }
    }
};

// Pre-allocated Latest-Value Cache (LVC) for a single Ticker Plant partition (single-writer).
// Maintains both the latest CanonicalEnvelope and a fixed-depth L2/L3 OrderBookL2,
// with per-slot seqlocks so off-hot-path readers can take consistent snapshots without blocking.
template <std::size_t MaxInstruments, std::size_t DepthLevels = 5>
class LatestValueCache {
    template <typename T>
    class AtomicSnapshot {
        static_assert(std::is_trivially_copyable_v<T>);
        static constexpr std::size_t kWordCount = (sizeof(T) + sizeof(std::uint64_t) - 1) /
                                                  sizeof(std::uint64_t);
        static constexpr std::size_t kStorageBytes = kWordCount * sizeof(std::uint64_t);

    public:
        void store(const T& value) noexcept {
            std::array<std::byte, kStorageBytes> bytes{};
            std::memcpy(bytes.data(), &value, sizeof(T));
            for (std::size_t i = 0; i < kWordCount; ++i) {
                std::uint64_t word = 0;
                std::memcpy(&word, bytes.data() + i * sizeof(word), sizeof(word));
                words_[i].store(word, std::memory_order_seq_cst);
            }
        }

        [[nodiscard]] T load() const noexcept {
            std::array<std::byte, kStorageBytes> bytes{};
            for (std::size_t i = 0; i < kWordCount; ++i) {
                const std::uint64_t word = words_[i].load(std::memory_order_seq_cst);
                std::memcpy(bytes.data() + i * sizeof(word), &word, sizeof(word));
            }
            T value{};
            std::memcpy(&value, bytes.data(), sizeof(T));
            return value;
        }

    private:
        std::array<std::atomic<std::uint64_t>, kWordCount> words_{};
    };

public:
    enum class SnapshotReadResult : std::uint8_t { Found, NotFound, Contended };
    struct Slot {
        std::atomic<std::uint64_t> seq_lock{0};
        std::atomic<std::uint64_t> instrument_id{0};
        AtomicSnapshot<CanonicalEnvelope> latest{};
        AtomicSnapshot<OrderBookL2<DepthLevels>> book{};
        OrderBookL2<DepthLevels> writer_book{};
        std::atomic<bool> occupied{false};
    };

    bool upsert(const CanonicalEnvelope& env) noexcept {
        const auto idx = env.header.instrument_id % MaxInstruments;
        // Linear probing within bounded pre-allocated array.
        for (std::size_t i = 0; i < MaxInstruments; ++i) {
            auto& slot = slots_[(idx + i) % MaxInstruments];
            if (!slot.occupied.load(std::memory_order_acquire) ||
                slot.instrument_id.load(std::memory_order_relaxed) == env.header.instrument_id) {
                const auto seq = slot.seq_lock.load(std::memory_order_relaxed);
                slot.seq_lock.store(seq + 1, std::memory_order_seq_cst);  // Odd: write in progress.

                slot.instrument_id.store(env.header.instrument_id, std::memory_order_relaxed);
                slot.latest.store(env);
                update_book(slot.writer_book, env);
                slot.book.store(slot.writer_book);
                slot.occupied.store(true, std::memory_order_relaxed);

                slot.seq_lock.store(seq + 2, std::memory_order_seq_cst);  // Even: consistent.
                return true;
            }
        }
        return false;
    }

    bool restore_snapshot(const CanonicalEnvelope& env,
                         const OrderBookL2<DepthLevels>& book) noexcept {
        const auto idx = env.header.instrument_id % MaxInstruments;
        for (std::size_t i = 0; i < MaxInstruments; ++i) {
            auto& slot = slots_[(idx + i) % MaxInstruments];
            if (!slot.occupied.load(std::memory_order_acquire) ||
                slot.instrument_id.load(std::memory_order_relaxed) == env.header.instrument_id) {
                const auto seq = slot.seq_lock.load(std::memory_order_relaxed);
                slot.seq_lock.store(seq + 1, std::memory_order_seq_cst);
                slot.instrument_id.store(env.header.instrument_id, std::memory_order_relaxed);
                slot.latest.store(env);
                slot.writer_book = book;
                slot.book.store(book);
                slot.occupied.store(true, std::memory_order_relaxed);
                slot.seq_lock.store(seq + 2, std::memory_order_seq_cst);
                return true;
            }
        }
        return false;
    }

    [[nodiscard]] std::optional<CanonicalEnvelope> get(
        std::uint64_t instrument_id) const noexcept {
        CanonicalEnvelope snapshot{};
        OrderBookL2<DepthLevels> book{};
        return read_snapshot(instrument_id, snapshot, book) == SnapshotReadResult::Found
                   ? std::optional<CanonicalEnvelope>{snapshot}
                   : std::nullopt;
    }

    // Wait-free / optimistic-read snapshot for off-hot-path query readers.
    // Never blocks the single-writer Ticker Plant partition thread.
    [[nodiscard]] bool try_read_snapshot(std::uint64_t instrument_id,
                                         CanonicalEnvelope& out_env,
                                         OrderBookL2<DepthLevels>& out_book) const noexcept {
        return read_snapshot(instrument_id, out_env, out_book) == SnapshotReadResult::Found;
    }

    [[nodiscard]] SnapshotReadResult read_snapshot(
        std::uint64_t instrument_id,
        CanonicalEnvelope& out_env,
        OrderBookL2<DepthLevels>& out_book) const noexcept {
        const auto idx = instrument_id % MaxInstruments;
        for (std::size_t i = 0; i < MaxInstruments; ++i) {
            const auto& slot = slots_[(idx + i) % MaxInstruments];
            if (!slot.occupied.load(std::memory_order_acquire)) return SnapshotReadResult::NotFound;
            if (slot.instrument_id.load(std::memory_order_relaxed) == instrument_id) {
                for (int attempt = 0; attempt < 16; ++attempt) {
                    const auto s1 = slot.seq_lock.load(std::memory_order_seq_cst);
                    if ((s1 & 1ULL) != 0ULL) {
                        for (int spin = 0; spin < (1 << (attempt < 6 ? attempt : 6)); ++spin) {
                            std::atomic_signal_fence(std::memory_order_seq_cst);
                        }
                        continue;
                    }
                    const auto instrument = slot.instrument_id.load(std::memory_order_relaxed);
                    out_env = slot.latest.load();
                    out_book = slot.book.load();
                    const auto s2 = slot.seq_lock.load(std::memory_order_seq_cst);
                    if (instrument != instrument_id) return SnapshotReadResult::NotFound;
                    if (s1 == s2) return SnapshotReadResult::Found;
                }
                return SnapshotReadResult::Contended;
            }
        }
        return SnapshotReadResult::NotFound;
    }

private:
    static void update_book(OrderBookL2<DepthLevels>& book, const CanonicalEnvelope& env) noexcept {
        if ((env.header.flags & kFlagSnapshot) != 0) book.clear();
        if (env.header.msg_type == MsgType::EquityL3) {
            book.apply_equity_l3(env.get_payload<EquityL3Payload>());
        } else if (env.header.msg_type == MsgType::EquityL3Replace) {
            book.apply_equity_replace(env.get_payload<EquityReplacePayload>());
        } else if (env.header.msg_type == MsgType::OptionQuote) {
            const auto q = env.get_payload<OptionQuotePayload>();
            book.apply_top_of_book(q.bid_price_ns, q.bid_size, q.ask_price_ns, q.ask_size);
        } else if (env.header.msg_type == MsgType::FixedIncomeQuote) {
            const auto q = env.get_payload<FixedIncomeQuotePayload>();
            const auto sz = static_cast<std::uint32_t>(q.notional > 0 ? 1U : 0U);
            book.apply_top_of_book(q.bid_price_ns, sz, q.ask_price_ns, sz);
        }
    }

    std::array<Slot, MaxInstruments> slots_{};
};

// Fixed-bucket latency histogram (nanoseconds) for zero-alloc observability.
class LatencyHistogram {
public:
    // Buckets: <1us, <5us, <10us, <50us, <100us, <500us, >=500us
    void record(std::uint64_t latency_ns) noexcept {
        count_.fetch_add(1, std::memory_order_relaxed);
        if (latency_ns < 1'000) buckets_[0].fetch_add(1, std::memory_order_relaxed);
        else if (latency_ns < 5'000) buckets_[1].fetch_add(1, std::memory_order_relaxed);
        else if (latency_ns < 10'000) buckets_[2].fetch_add(1, std::memory_order_relaxed);
        else if (latency_ns < 50'000) buckets_[3].fetch_add(1, std::memory_order_relaxed);
        else if (latency_ns < 100'000) buckets_[4].fetch_add(1, std::memory_order_relaxed);
        else if (latency_ns < 500'000) buckets_[5].fetch_add(1, std::memory_order_relaxed);
        else buckets_[6].fetch_add(1, std::memory_order_relaxed);
    }

    [[nodiscard]] std::uint64_t count() const noexcept {
        return count_.load(std::memory_order_relaxed);
    }
    [[nodiscard]] std::uint64_t bucket(std::size_t i) const noexcept {
        return buckets_[i].load(std::memory_order_relaxed);
    }

private:
    std::atomic<std::uint64_t> count_{0};
    std::array<std::atomic<std::uint64_t>, 7> buckets_{};
};

struct PartitionFanoutMetrics {
    std::uint64_t events_processed{0};
    std::uint64_t dist_push_failures{0};
    std::uint64_t archive_push_failures{0};
    double dist_high_watermark{0.0};
    double archive_high_watermark{0.0};
};

// Single-writer Ticker Plant Partition:
// Sequences events, updates LVC + L2/L3 book, records latency, and fans out to real-time & archival rings.
// Cache-line aligned to prevent false sharing when partitions run on dedicated cores/NUMA nodes.
template <std::size_t RingCap, std::size_t MaxInstruments, std::size_t DepthLevels = 5>
class alignas(kCacheLineSize) TickerPlantPartition {
public:
    TickerPlantPartition(std::size_t partition_id,
                         SpscRingBuffer<CanonicalEnvelope, RingCap>& dist_ring,
                         SpscRingBuffer<CanonicalEnvelope, RingCap>& archive_ring) noexcept
        : partition_id_(partition_id), dist_ring_(dist_ring), archive_ring_(archive_ring) {}

    // Single-writer hot-path step: never drops inside Ticker Plant; returns false only if edge ring is full.
    bool process(CanonicalEnvelope env, std::uint64_t now_ns) noexcept {
        env.header.partition_seq =
            partition_seq_.fetch_add(1, std::memory_order_relaxed) + 1;
        if (!lvc_.upsert(env)) {
            lvc_insert_failures_.fetch_add(1, std::memory_order_relaxed);
        }
        events_processed_.fetch_add(1, std::memory_order_relaxed);

        if (now_ns >= env.header.ingest_ts_ns) {
            latency_hist_.record(now_ns - env.header.ingest_ts_ns);
        }

        // Archival path is non-blocking; if archive ring is saturated, background agent must drain faster.
        if (!archive_ring_.try_push(env)) {
            archive_push_failures_.fetch_add(1, std::memory_order_relaxed);
        }
        const double arch_fill = archive_ring_.fill_ratio();
        if (arch_fill > archive_high_watermark_.load(std::memory_order_relaxed)) {
            archive_high_watermark_.store(arch_fill, std::memory_order_relaxed);
        }

        const bool dist_ok = dist_ring_.try_push(env);
        if (!dist_ok) {
            dist_push_failures_.fetch_add(1, std::memory_order_relaxed);
        }
        const double dist_fill = dist_ring_.fill_ratio();
        if (dist_fill > dist_high_watermark_.load(std::memory_order_relaxed)) {
            dist_high_watermark_.store(dist_fill, std::memory_order_relaxed);
        }
        return dist_ok;
    }

    [[nodiscard]] std::optional<CanonicalEnvelope> snapshot(
        std::uint64_t instrument_id) const noexcept {
        return lvc_.get(instrument_id);
    }

    [[nodiscard]] bool read_book_snapshot(std::uint64_t instrument_id,
                                          CanonicalEnvelope& out_env,
                                          OrderBookL2<DepthLevels>& out_book) const noexcept {
        return lvc_.try_read_snapshot(instrument_id, out_env, out_book);
    }

    bool import_book_snapshot(const CanonicalEnvelope& env,
                              const OrderBookL2<DepthLevels>& book) noexcept {
        return lvc_.restore_snapshot(env, book);
    }

    [[nodiscard]] std::uint64_t partition_seq() const noexcept {
        return partition_seq_.load(std::memory_order_relaxed);
    }
    [[nodiscard]] const LatencyHistogram& latency_histogram() const noexcept { return latency_hist_; }
    [[nodiscard]] PartitionFanoutMetrics fanout_metrics() const noexcept {
        return {
            .events_processed = events_processed_.load(std::memory_order_relaxed),
            .dist_push_failures = dist_push_failures_.load(std::memory_order_relaxed),
            .archive_push_failures = archive_push_failures_.load(std::memory_order_relaxed),
            .dist_high_watermark = dist_high_watermark_.load(std::memory_order_relaxed),
            .archive_high_watermark = archive_high_watermark_.load(std::memory_order_relaxed),
        };
    }
    [[nodiscard]] std::uint64_t lvc_insert_failures() const noexcept {
        return lvc_insert_failures_.load(std::memory_order_relaxed);
    }
    [[nodiscard]] std::size_t partition_id() const noexcept { return partition_id_; }

private:
    std::size_t partition_id_;
    std::atomic<std::uint64_t> partition_seq_{0};
    LatestValueCache<MaxInstruments, DepthLevels> lvc_{};
    LatencyHistogram latency_hist_{};
    std::atomic<std::uint64_t> events_processed_{0};
    std::atomic<std::uint64_t> dist_push_failures_{0};
    std::atomic<std::uint64_t> archive_push_failures_{0};
    std::atomic<double> dist_high_watermark_{0.0};
    std::atomic<double> archive_high_watermark_{0.0};
    std::atomic<std::uint64_t> lvc_insert_failures_{0};
    SpscRingBuffer<CanonicalEnvelope, RingCap>& dist_ring_;
    SpscRingBuffer<CanonicalEnvelope, RingCap>& archive_ring_;
};

}  // namespace md::hotpath
