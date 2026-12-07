#include "lse_mitch_adapter.hpp"
#include "marketdata_pipeline.hpp"
#include "opra_adapter.hpp"

#include <cassert>
#include <cstddef>
#include <cstdint>
#include <iostream>
#include <vector>

using namespace md::adapters;
using namespace md::hotpath;
using namespace md::archive;
using namespace md::recovery;
using namespace md::platform;

namespace {

void put_be16(std::vector<std::byte>& b, std::size_t o, std::uint16_t v) {
    b[o] = static_cast<std::byte>((v >> 8) & 0xFF);
    b[o + 1] = static_cast<std::byte>(v & 0xFF);
}

void put_be32(std::vector<std::byte>& b, std::size_t o, std::uint32_t v) {
    b[o] = static_cast<std::byte>((v >> 24) & 0xFF);
    b[o + 1] = static_cast<std::byte>((v >> 16) & 0xFF);
    b[o + 2] = static_cast<std::byte>((v >> 8) & 0xFF);
    b[o + 3] = static_cast<std::byte>(v & 0xFF);
}

void put_be64(std::vector<std::byte>& b, std::size_t o, std::uint64_t v) {
    for (std::size_t i = 0; i < 8; ++i) {
        b[o + i] = static_cast<std::byte>((v >> ((7 - i) * 8)) & 0xFF);
    }
}

void put_le16(std::vector<std::byte>& b, std::size_t o, std::uint16_t v) {
    b[o] = static_cast<std::byte>(v & 0xFF);
    b[o + 1] = static_cast<std::byte>((v >> 8) & 0xFF);
}

void put_le32(std::vector<std::byte>& b, std::size_t o, std::uint32_t v) {
    b[o] = static_cast<std::byte>(v & 0xFF);
    b[o + 1] = static_cast<std::byte>((v >> 8) & 0xFF);
    b[o + 2] = static_cast<std::byte>((v >> 16) & 0xFF);
    b[o + 3] = static_cast<std::byte>((v >> 24) & 0xFF);
}

void put_le64(std::vector<std::byte>& b, std::size_t o, std::uint64_t v) {
    for (std::size_t i = 0; i < 8; ++i) {
        b[o + i] = static_cast<std::byte>((v >> (i * 8)) & 0xFF);
    }
}

class MockSink final : public IObjectSink {
public:
    bool put_segment(std::uint64_t, const std::byte*, std::size_t) noexcept override { return true; }
};

class MockReplay final : public IReplayClient {
public:
    bool request_replay(const ReplayRequest&) noexcept override { return true; }
};

void test_opra_adapter() {
    OpraAdapter opra(/*venue_id=*/3);
    FeedSessionDriver driver(opra);
    MockSink sink;
    MockReplay replay;
    MarketDataPlatform<2, 64, 64, 4, 1> platform(sink, replay, /*venue_id=*/3, /*hot_threshold=*/100);

    std::vector<std::byte> msg(2 + 37, std::byte{0});
    put_be16(msg, 0, 37);
    msg[2] = static_cast<std::byte>('Q');
    put_be32(msg, 3, 9001);               // security_id
    put_be64(msg, 7, 1);                  // venue_seq
    put_be64(msg, 15, 1'000'000);         // exch_ts
    put_be32(msg, 23, 52'500);            // $5.25 (4 decimals) -> 5.25e9 ns
    put_be32(msg, 27, 53'000);            // $5.30 (4 decimals) -> 5.30e9 ns
    put_be32(msg, 31, 10);                // bid_size
    put_be32(msg, 35, 25);                // ask_size

    const std::size_t decoded = driver.process_datagram(
        msg.data(), msg.size(), 1'001'000,
        [&](const CanonicalEnvelope& env) {
            platform.on_feed_packet(env, kFlagLineA, 1'002'000);
        });
    assert(decoded == 1);

    CanonicalEnvelope snap_env{};
    OrderBookL2<5> snap_book{};
    assert(platform.read_book_snapshot(9001, 1, snap_env, snap_book));
    assert(snap_env.header.msg_type == MsgType::OptionQuote);
    assert(snap_book.bids[0].price_ns == 5'250'000'000LL);
    assert(snap_book.bids[0].size == 10);
    assert(snap_book.asks[0].price_ns == 5'300'000'000LL);
    assert(snap_book.asks[0].size == 25);
}

void test_lse_mitch_adapter() {
    LseMitchAdapter<512> mitch(/*venue_id=*/4, /*initial_seq=*/1);
    FeedSessionDriver driver(mitch);
    MockSink sink;
    MockReplay replay;
    MarketDataPlatform<2, 64, 64, 4, 1> platform(sink, replay, /*venue_id=*/4, /*hot_threshold=*/100);

    // Add Order (36 bytes LE) then Delete Order (23 bytes LE)
    std::vector<std::byte> add(36, std::byte{0});
    put_le16(add, 0, 36);
    add[2] = static_cast<std::byte>('A');
    put_le64(add, 3, 2'000'000);
    put_le64(add, 11, 7777);
    add[19] = static_cast<std::byte>('B');
    put_le32(add, 20, 250);
    put_le32(add, 24, 123);
    put_le64(add, 28, 42'000'000'000ULL);

    std::vector<std::byte> del(23, std::byte{0});
    put_le16(del, 0, 23);
    del[2] = static_cast<std::byte>('D');
    put_le64(del, 3, 2'005'000);
    put_le64(del, 11, 7777);
    put_le32(del, 19, 123);

    std::vector<std::byte> pkt;
    pkt.insert(pkt.end(), add.begin(), add.end());
    pkt.insert(pkt.end(), del.begin(), del.end());

    const std::size_t decoded = driver.process_datagram(
        pkt.data(), pkt.size(), 2'006'000,
        [&](const CanonicalEnvelope& env) {
            platform.on_feed_packet(env, kFlagLineA, 2'007'000);
        });
    assert(decoded == 2);

    CanonicalEnvelope snap_env{};
    OrderBookL2<5> snap_book{};
    assert(platform.read_book_snapshot(123, 2, snap_env, snap_book));
    assert(snap_book.bid_levels == 0);  // Order 7777 was deleted cleanly from L2 book
}

void test_lse_order_table_reuses_terminal_slots() {
    LseMitchAdapter<8> adapter(4, 1);
    std::uint64_t order_id = 1;
    std::vector<std::byte> add(36, std::byte{0});
    put_le16(add, 0, 36);
    add[2] = static_cast<std::byte>('A');
    add[19] = static_cast<std::byte>('B');
    put_le32(add, 20, 250);
    put_le32(add, 24, 123);
    put_le64(add, 28, 42'000'000'000ULL);
    std::vector<std::byte> del(23, std::byte{0});
    put_le16(del, 0, 23);
    del[2] = static_cast<std::byte>('D');
    put_le32(del, 19, 123);
    for (std::uint64_t i = 0; i < 100'000; ++i) {
        put_le64(add, 3, i + 1);
        put_le64(add, 11, order_id);
        assert(adapter.decode_next(add.data(), add.size(), i + 2).status == DecodeStatus::Ok);

        put_le64(del, 3, i + 3);
        put_le64(del, 11, order_id);
        const auto deleted = adapter.decode_next(del.data(), del.size(), i + 4);
        assert(deleted.status == DecodeStatus::Ok);
        assert(deleted.envelope.get_payload<EquityL3Payload>().size == 250);
        ++order_id;
    }
    assert(adapter.order_table_overflows() == 0);
}

}  // namespace

int main() {
    test_opra_adapter();
    test_lse_mitch_adapter();
    test_lse_order_table_reuses_terminal_slots();
    std::cout << "All C++20 additional venue adapter checks passed!\n";
    return 0;
}
