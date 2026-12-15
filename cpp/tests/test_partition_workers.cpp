#include "marketdata_pipeline.hpp"

#include <array>
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <iostream>

namespace {

class NullSink final : public md::archive::IObjectSink {
public:
    bool put_segment(std::uint64_t, const std::byte*, std::size_t) noexcept override {
        return true;
    }
};

class NullReplay final : public md::recovery::IReplayClient {
public:
    bool request_replay(const md::recovery::ReplayRequest&) noexcept override { return true; }
};

md::hotpath::CanonicalEnvelope make_add(std::uint64_t seq) {
    md::hotpath::CanonicalEnvelope env{};
    env.header.msg_type = md::hotpath::MsgType::EquityL3;
    env.header.instrument_id = 42;
    env.header.venue_seq = seq;
    env.header.exchange_ts_ns = 100'000 + seq;
    env.header.ingest_ts_ns = 200'000 + seq;
    const md::hotpath::EquityL3Payload add{
        .order_id = seq,
        .price_ns = 1'500'000'000,
        .size = 10,
        .side = 0,
        .action = 0,
    };
    env.set_payload(add);
    return env;
}

void test_partition_workers_preserve_order_and_migration_snapshot() {
    using Platform = md::platform::MarketDataPlatform<2, 512, 64, 16, 2>;
    NullSink sink;
    NullReplay replay;
    Platform platform(sink, replay, /*venue_id=*/1, /*hot_threshold=*/2);

    std::array<std::int32_t, Platform::kTotalPartitions> worker_cores{};
    worker_cores.fill(-1);
    assert(platform.start_partition_workers(worker_cores));
    assert(platform.partition_workers_enabled());

    constexpr std::uint64_t kEvents = 256;
    for (std::uint64_t seq = 1; seq <= kEvents; ++seq) {
        platform.on_feed_packet(make_add(seq), md::hotpath::kFlagLineA, 300'000 + seq);
    }
    platform.wait_for_partition_workers_idle();

    std::uint64_t distributed = 0;
    for (std::size_t pid = 0; pid < Platform::kTotalPartitions; ++pid) {
        distributed += platform.poll_distribution(
            pid, 1'000'000,
            [](const md::hotpath::CanonicalEnvelope&) noexcept {});
    }
    assert(distributed == kEvents);

    std::uint64_t processed = 0;
    for (std::size_t pid = 0; pid < Platform::kTotalPartitions; ++pid) {
        processed += platform.partition_metrics(pid).events_processed;
    }
    assert(processed == kEvents);
    assert(platform.worker_queue_push_failures() == 0);
    assert(platform.resolve_partition_for(42, kEvents) >= Platform::kFirstFastLaneIdx);

    md::hotpath::CanonicalEnvelope snapshot{};
    md::hotpath::OrderBookL2<5> book{};
    assert(platform.read_book_snapshot(42, kEvents, snapshot, book));
    assert(snapshot.header.venue_seq == kEvents);
    assert(platform.lvc_insert_failures() == 0);

    std::cout << "Per-partition worker queue and migration checks passed\n";
}

}  // namespace

int main() {
    test_partition_workers_preserve_order_and_migration_snapshot();
}
