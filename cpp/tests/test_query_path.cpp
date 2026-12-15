#include "query_path.hpp"

#include <array>
#include <cassert>
#include <iostream>
#include <thread>
#include <vector>

using namespace md::hotpath;
using namespace md::archive;
using namespace md::recovery;
using namespace md::platform;
using namespace md::query;

namespace {

class MockS3Sink final : public IObjectSink {
public:
    bool put_segment(std::uint64_t, const std::byte*, std::size_t size_bytes) noexcept override {
        ++segments;
        bytes += size_bytes;
        return true;
    }
    std::uint64_t segments{0};
    std::size_t bytes{0};
};

class FailOnceSink final : public IObjectSink {
public:
    bool put_segment(std::uint64_t, const std::byte*, std::size_t) noexcept override {
        return calls++ > 0;
    }
    std::uint64_t calls{0};
};

class MockReplay final : public IReplayClient {
public:
    bool request_replay(const ReplayRequest&) noexcept override { return true; }
};

class MockArchiveReader final : public IArchiveHistoryReader {
public:
    std::vector<CanonicalEnvelope> archived_events;

    std::size_t read_history(const HistoryQuery& query,
                             CanonicalEnvelope* out_buf,
                             std::size_t max_out) noexcept override {
        std::size_t written = 0;
        for (const auto& e : archived_events) {
            if (e.header.instrument_id == query.instrument_id &&
                e.header.ingest_ts_ns >= query.from_ts_ns &&
                e.header.ingest_ts_ns <= query.to_ts_ns) {
                if (written >= max_out) break;
                out_buf[written++] = e;
            }
        }
        return written;
    }
};

CanonicalEnvelope make_tick(std::uint64_t inst,
                            std::uint64_t seq,
                            std::int64_t price_ns,
                            std::uint64_t ts_ns) {
    CanonicalEnvelope env{};
    env.header.msg_type = MsgType::EquityL3;
    env.header.asset_class = AssetClass::Equity;
    env.header.instrument_id = inst;
    env.header.venue_seq = seq;
    env.header.exchange_ts_ns = ts_ns - 100;
    env.header.ingest_ts_ns = ts_ns;
    env.set_payload(EquityL3Payload{
        .order_id = seq,
        .price_ns = price_ns,
        .size = 100,
        .side = 0,
        .action = 0,
    });
    return env;
}

void test_snapshot_and_hot_plus_deep_history() {
    MockS3Sink s3_sink;
    HotTickStore<4> hot_store;  // Retains latest 4 ticks
    HotStoreTeeSink<4> tee_sink(hot_store, s3_sink);
    MockReplay replay;

    using PlatformT = MarketDataPlatform<2, 64, 64, 2, 1>;
    PlatformT platform(tee_sink, replay, /*venue_id=*/1, /*hot_threshold=*/100);

    // Pre-populate deep archive with older ticks (ts 1000, 2000)
    MockArchiveReader deep_archive;
    deep_archive.archived_events.push_back(make_tick(55, 1, 90'000, 1000));
    deep_archive.archived_events.push_back(make_tick(55, 2, 91'000, 2000));

    // Ingest 6 real-time ticks (seq 1..6, ts 3000..8000) -> hot_store(cap=4) will retain 5000..8000
    for (std::uint64_t i = 0; i < 6; ++i) {
        const auto seq = 1 + i;
        const auto ts = 3000 + i * 1000;
        platform.on_feed_packet(
            make_tick(55, seq, static_cast<std::int64_t>(92'000 + i * 1000), ts),
            kFlagLineA,
            ts + 50);
    }

    // Background archival thread drains all buffered rings into tee_sink -> populates hot_store + s3_sink
    for (int i = 0; i < 4; ++i) {
        platform.poll_archival(1'000'000'000ULL + static_cast<std::uint64_t>(i) * 100'000'000ULL);
    }
    assert(platform.try_flush_all_archival(2'000'000'000ULL));
    assert(s3_sink.segments >= 3);
    assert(hot_store.total_appended() == 6);
    assert(hot_store.retained_count() == 4);
    assert(hot_store.oldest_retained_ts_ns() == 5000);

    SnapshotAndHistoryService<PlatformT, 4> query_svc(platform, hot_store, &deep_archive);

    // 1. Wait-free LVC + L2 book snapshot read
    CanonicalEnvelope snap_env{};
    OrderBookL2<5> snap_book{};
    assert(query_svc.query_snapshot(55, 6, snap_env, snap_book));
    assert(snap_env.header.venue_seq == 6);
    assert(snap_book.bid_levels == 5);  // Top 5 levels retained in L2 book

    // 2. Hot-store-only query (from_ts 6000..8000)
    std::array<CanonicalEnvelope, 16> out{};
    const auto hot_res = query_svc.query_history(
        HistoryQuery{.instrument_id = 55, .from_ts_ns = 6000, .to_ts_ns = 8000, .max_events = 16},
        out.data(),
        out.size());
    assert(!hot_res.archive_fallback_used);
    assert(hot_res.source == QuerySource::HotTickStore);
    assert(hot_res.count == 3);  // ts 6000, 7000, 8000
    assert(out[0].header.ingest_ts_ns == 6000);
    assert(out[2].header.ingest_ts_ns == 8000);

    // 3. Merged deep-archive + hot-store query (from_ts 1000..8000)
    const auto merged_res = query_svc.query_history(
        HistoryQuery{.instrument_id = 55, .from_ts_ns = 1000, .to_ts_ns = 8000, .max_events = 16},
        out.data(),
        out.size());
    assert(merged_res.archive_fallback_used);
    assert(merged_res.source == QuerySource::MergedHotAndArchive);
    assert(merged_res.count == 6);  // 2 from deep archive (1000, 2000) + 4 from hot store (5000..8000)
    assert(out[0].header.ingest_ts_ns == 1000);
    assert(out[1].header.ingest_ts_ns == 2000);
    assert(out[2].header.ingest_ts_ns == 5000);
    assert(out[5].header.ingest_ts_ns == 8000);

    // 4. Truncation check when caller buffer is smaller than matching range
    const auto trunc_res = query_svc.query_history(
        HistoryQuery{.instrument_id = 55, .from_ts_ns = 5000, .to_ts_ns = 8000, .max_events = 2},
        out.data(),
        2);
    assert(trunc_res.count == 2);
    assert(trunc_res.truncated);
}

void test_tee_sink_does_not_duplicate_failed_segments() {
    HotTickStore<8> hot_store;
    FailOnceSink downstream;
    HotStoreTeeSink<8> tee(hot_store, downstream);
    const auto env = make_tick(7, 1, 100, 1'000);
    assert(!tee.put_segment(1, reinterpret_cast<const std::byte*>(&env), sizeof(env)));
    assert(hot_store.total_appended() == 0);
    assert(tee.put_segment(1, reinterpret_cast<const std::byte*>(&env), sizeof(env)));
    assert(hot_store.total_appended() == 1);
}

void test_hot_tick_store_concurrent_read_is_race_free() {
    HotTickStore<8> store;
    std::atomic<bool> done{false};
    std::thread reader([&] {
        std::array<CanonicalEnvelope, 8> out{};
        while (!done.load(std::memory_order_acquire)) {
            bool truncated = false;
            const auto n = store.query_range(99, 0, UINT64_MAX, out.data(), out.size(), truncated);
            for (std::size_t i = 0; i < n; ++i) {
                const auto payload = out[i].get_payload<EquityL3Payload>();
                assert(payload.order_id == out[i].header.venue_seq);
                assert(payload.price_ns == static_cast<std::int64_t>(payload.order_id * 10));
            }
        }
    });
    for (std::uint64_t seq = 1; seq <= 50'000; ++seq) {
        store.append(make_tick(99, seq, static_cast<std::int64_t>(seq * 10), seq));
    }
    done.store(true, std::memory_order_release);
    reader.join();
}

}  // namespace

int main() {
    test_snapshot_and_hot_plus_deep_history();
    test_tee_sink_does_not_duplicate_failed_segments();
    test_hot_tick_store_concurrent_read_is_race_free();
    std::cout << "All C++20 query-path checks passed!\n";
    return 0;
}
