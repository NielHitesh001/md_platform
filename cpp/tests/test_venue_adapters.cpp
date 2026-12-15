#include "itch_adapter.hpp"
#include "marketdata_pipeline.hpp"
#include "mdp_adapter.hpp"

#include <cassert>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <iostream>
#include <vector>

using namespace md::adapters;
using namespace md::hotpath;
using namespace md::archive;
using namespace md::recovery;
using namespace md::platform;

namespace {

void write_be16(std::vector<std::byte>& buf, std::size_t off, std::uint16_t v) {
    buf[off] = static_cast<std::byte>((v >> 8) & 0xFF);
    buf[off + 1] = static_cast<std::byte>(v & 0xFF);
}

void write_be32(std::vector<std::byte>& buf, std::size_t off, std::uint32_t v) {
    buf[off] = static_cast<std::byte>((v >> 24) & 0xFF);
    buf[off + 1] = static_cast<std::byte>((v >> 16) & 0xFF);
    buf[off + 2] = static_cast<std::byte>((v >> 8) & 0xFF);
    buf[off + 3] = static_cast<std::byte>(v & 0xFF);
}

void write_be48(std::vector<std::byte>& buf, std::size_t off, std::uint64_t v) {
    for (std::size_t i = 0; i < 6; ++i) {
        buf[off + i] = static_cast<std::byte>((v >> ((5 - i) * 8)) & 0xFF);
    }
}

void write_be64(std::vector<std::byte>& buf, std::size_t off, std::uint64_t v) {
    for (std::size_t i = 0; i < 8; ++i) {
        buf[off + i] = static_cast<std::byte>((v >> ((7 - i) * 8)) & 0xFF);
    }
}

void write_le16(std::vector<std::byte>& buf, std::size_t off, std::uint16_t v) {
    buf[off] = static_cast<std::byte>(v & 0xFF);
    buf[off + 1] = static_cast<std::byte>((v >> 8) & 0xFF);
}

void write_le32(std::vector<std::byte>& buf, std::size_t off, std::uint32_t v) {
    buf[off] = static_cast<std::byte>(v & 0xFF);
    buf[off + 1] = static_cast<std::byte>((v >> 8) & 0xFF);
    buf[off + 2] = static_cast<std::byte>((v >> 16) & 0xFF);
    buf[off + 3] = static_cast<std::byte>((v >> 24) & 0xFF);
}

void write_le64(std::vector<std::byte>& buf, std::size_t off, std::uint64_t v) {
    for (std::size_t i = 0; i < 8; ++i) {
        buf[off + i] = static_cast<std::byte>((v >> (i * 8)) & 0xFF);
    }
}

std::vector<std::byte> encode_itch_add(std::uint16_t locate,
                                       std::uint64_t ts_ns,
                                       std::uint64_t order_ref,
                                       char side,
                                       std::uint32_t shares,
                                       std::uint32_t price_1e4) {
    std::vector<std::byte> msg(2 + 36, std::byte{0});
    write_be16(msg, 0, 36);
    msg[2] = static_cast<std::byte>('A');
    write_be16(msg, 3, locate);
    write_be48(msg, 7, ts_ns);
    write_be64(msg, 13, order_ref);
    msg[21] = static_cast<std::byte>(side);
    write_be32(msg, 22, shares);
    write_be32(msg, 34, price_1e4);
    return msg;
}

std::vector<std::byte> encode_itch_exec(std::uint16_t locate,
                                        std::uint64_t ts_ns,
                                        std::uint64_t order_ref,
                                        std::uint32_t exec_shares) {
    std::vector<std::byte> msg(2 + 31, std::byte{0});
    write_be16(msg, 0, 31);
    msg[2] = static_cast<std::byte>('E');
    write_be16(msg, 3, locate);
    write_be48(msg, 7, ts_ns);
    write_be64(msg, 13, order_ref);
    write_be32(msg, 21, exec_shares);
    return msg;
}

std::vector<std::byte> encode_itch_delete(std::uint16_t locate,
                                         std::uint64_t ts,
                                         std::uint64_t order_ref) {
    std::vector<std::byte> msg(2 + 19, std::byte{0});
    write_be16(msg, 0, 19);
    msg[2] = std::byte{'D'};
    write_be16(msg, 3, locate);
    write_be48(msg, 7, ts);
    write_be64(msg, 13, order_ref);
    return msg;
}

std::vector<std::byte> encode_itch_replace(std::uint16_t locate,
                                           std::uint64_t ts,
                                           std::uint64_t orig_ref,
                                           std::uint64_t new_ref,
                                           std::uint32_t shares,
                                           std::uint32_t price_1e4) {
    std::vector<std::byte> msg(2 + 35, std::byte{0});
    write_be16(msg, 0, 35);
    msg[2] = std::byte{'U'};
    write_be16(msg, 3, locate);
    write_be48(msg, 7, ts);
    write_be64(msg, 13, orig_ref);
    write_be64(msg, 21, new_ref);
    write_be32(msg, 29, shares);
    write_be32(msg, 33, price_1e4);
    return msg;
}

std::vector<std::byte> encode_itch_unknown(std::uint16_t len) {
    std::vector<std::byte> msg(2 + len, std::byte{0});
    write_be16(msg, 0, len);
    msg[2] = static_cast<std::byte>('Z');
    return msg;
}

std::vector<std::byte> encode_itch_add_mpid(std::uint16_t locate,
                                           std::uint64_t ts,
                                           std::uint64_t order_ref,
                                           char side,
                                           std::uint32_t shares,
                                           std::uint32_t price_1e4) {
    auto msg = encode_itch_add(locate, ts, order_ref, side, shares, price_1e4);
    msg.resize(42, std::byte{0});
    write_be16(msg, 0, 40);
    msg[2] = static_cast<std::byte>('F');
    return msg;
}

std::vector<std::byte> encode_itch_exec_price(std::uint16_t locate,
                                              std::uint64_t ts,
                                              std::uint64_t order_ref,
                                              std::uint32_t shares,
                                              std::uint32_t price_1e4) {
    std::vector<std::byte> msg(36, std::byte{0});
    write_be16(msg, 0, 34);
    msg[2] = static_cast<std::byte>('C');
    write_be16(msg, 3, locate);
    write_be48(msg, 7, ts);
    write_be64(msg, 13, order_ref);
    write_be32(msg, 21, shares);
    write_be32(msg, 32, price_1e4);
    return msg;
}

std::vector<std::byte> encode_mdp_option_quote(std::uint64_t sec_id,
                                               std::uint64_t seq,
                                               std::uint64_t ts_ns,
                                               std::int64_t bid_px_ns,
                                               std::int64_t ask_px_ns,
                                               std::uint32_t bid_sz,
                                               std::uint32_t ask_sz,
                                               std::int32_t iv_bps,
                                               std::int32_t delta_bps) {
    std::vector<std::byte> msg(60, std::byte{0});
    write_le16(msg, 0, 60);
    write_le16(msg, 2, Mdp3Adapter::kTemplateOptionQuote);
    write_le64(msg, 4, sec_id);
    write_le64(msg, 12, seq);
    write_le64(msg, 20, ts_ns);
    write_le64(msg, 28, static_cast<std::uint64_t>(bid_px_ns));
    write_le64(msg, 36, static_cast<std::uint64_t>(ask_px_ns));
    write_le32(msg, 44, bid_sz);
    write_le32(msg, 48, ask_sz);
    write_le32(msg, 52, static_cast<std::uint32_t>(iv_bps));
    write_le32(msg, 56, static_cast<std::uint32_t>(delta_bps));
    return msg;
}

class MockSink final : public IObjectSink {
public:
    bool put_segment(std::uint64_t, const std::byte*, std::size_t) noexcept override {
        ++segments;
        return true;
    }
    std::uint64_t segments{0};
};

class MockReplay final : public IReplayClient {
public:
    bool request_replay(const ReplayRequest&) noexcept override {
        ++requests;
        return true;
    }
    std::uint64_t requests{0};
};

void test_itch_adapter_and_platform_integration() {
    Itch50Adapter<1024> itch(/*venue_id=*/1, /*initial_seq=*/1);
    FeedSessionDriver driver(itch);

    MockSink sink;
    MockReplay replay;
    MarketDataPlatform<2, 64, 64, 4, 1> platform(sink, replay, /*venue_id=*/1, /*hot_threshold=*/100);

    // Multi-message datagram: Add Bid 100 @ 150.25 -> Unknown ('Z') -> Partial Execute 40
    auto m1 = encode_itch_add(42, 1'000'000, 9001, 'B', 100, 1'502'500);  // $150.25 -> 1502500 * 1e5 ns
    auto m2 = encode_itch_unknown(10);
    auto m3 = encode_itch_exec(42, 1'001'000, 9001, 40);

    std::vector<std::byte> datagram;
    datagram.insert(datagram.end(), m1.begin(), m1.end());
    datagram.insert(datagram.end(), m2.begin(), m2.end());
    datagram.insert(datagram.end(), m3.begin(), m3.end());

    const std::size_t decoded = driver.process_datagram(
        datagram.data(), datagram.size(), 1'002'000,
        [&](const CanonicalEnvelope& env) {
            platform.on_feed_packet(env, kFlagLineA, 1'003'000);
        });
    assert(decoded == 2);
    assert(driver.metrics().messages_decoded == 2);
    assert(driver.metrics().unsupported_messages == 1);
    assert(driver.metrics().malformed_packets == 0);
    platform.poll_pending_reorder(2'003'000);

    // Verify L2 book inside TickerPlantPartition reflects 100 - 40 = 60 remaining at $150.25
    CanonicalEnvelope snap_env{};
    OrderBookL2<5> snap_book{};
    assert(platform.read_book_snapshot(42, 3, snap_env, snap_book));
    assert(snap_book.bid_levels == 1);
    assert(snap_book.bids[0].price_ns == 150'250'000'000LL);
    assert(snap_book.bids[0].size == 60);

    // Truncated trailing bytes -> NeedMoreData without crashing
    const auto trunc = itch.decode_next(m1.data(), 10, 1'004'000);
    assert(trunc.status == DecodeStatus::NeedMoreData);
}

void test_itch_delete_and_replace_update_book() {
    Itch50Adapter<16> itch(1, 1);
    FeedSessionDriver driver(itch);
    MockSink sink;
    MockReplay replay;
    MarketDataPlatform<2, 64, 64, 4, 1> platform(sink, replay, 1, 10'000);
    const std::array messages{
        encode_itch_add(42, 1'000, 1, 'B', 100, 1'000'000),
        encode_itch_add(42, 2'000, 2, 'B', 50, 990'000),
        encode_itch_delete(42, 3'000, 1),
        encode_itch_replace(42, 4'000, 2, 3, 100, 980'000),
    };
    std::uint64_t now = 10'000;
    for (const auto& msg : messages) {
        assert(driver.process_datagram(msg.data(), msg.size(), now,
                                       [&](const CanonicalEnvelope& env) {
                                           platform.on_feed_packet(env, kFlagLineA, now + 1);
                                       }) == 1);
        now += 1'000;
    }
    CanonicalEnvelope latest{};
    OrderBookL2<5> book{};
    assert(platform.read_book_snapshot(42, 4, latest, book));
    assert(book.bid_levels == 1);
    assert(book.bids[0].price_ns == 98'000'000'000LL);
    assert(book.bids[0].size == 100);
}

void test_itch_order_table_reuses_terminal_slots() {
    Itch50Adapter<8> itch(1, 1);
    std::uint64_t timestamp = 1;
    for (std::uint64_t i = 1; i <= 100'000; ++i) {
        const auto add = encode_itch_add(42, timestamp++, i, 'B', 10, 1'000'000);
        const auto added = itch.decode_next(add.data(), add.size(), timestamp++);
        assert(added.status == DecodeStatus::Ok);
        const auto del = encode_itch_delete(42, timestamp++, i);
        const auto deleted = itch.decode_next(del.data(), del.size(), timestamp++);
        assert(deleted.status == DecodeStatus::Ok);
        const auto payload = deleted.envelope.get_payload<EquityL3Payload>();
        assert(payload.order_id == i);
        assert(payload.size == 10);
    }
    assert(itch.order_table_overflows() == 0);
}

void test_itch_attributed_add_and_execution_with_price() {
    Itch50Adapter<16> itch(1, 1);
    const auto add = encode_itch_add_mpid(42, 1'000, 77, 'S', 50, 1'000'000);
    const auto added = itch.decode_next(add.data(), add.size(), 2'000);
    assert(added.status == DecodeStatus::Ok);
    const auto add_payload = added.envelope.get_payload<EquityL3Payload>();
    assert(add_payload.order_id == 77 && add_payload.size == 50 && add_payload.side == 1);

    const auto execution = encode_itch_exec_price(42, 3'000, 77, 50, 990'000);
    const auto executed = itch.decode_next(execution.data(), execution.size(), 4'000);
    assert(executed.status == DecodeStatus::Ok);
    const auto exec_payload = executed.envelope.get_payload<EquityL3Payload>();
    assert(exec_payload.action == 3 && exec_payload.size == 50 && exec_payload.price_ns == 99'000'000'000LL);
}

void test_mdp3_adapter() {
    Mdp3Adapter mdp(/*venue_id=*/2);
    FeedSessionDriver driver(mdp);

    const auto q = encode_mdp_option_quote(
        777, 10, 5'000'000, 2'500'000'000LL, 2'600'000'000LL, 15, 20, 2450, 5200);

    std::vector<CanonicalEnvelope> out;
    const std::size_t count = driver.process_datagram(
        q.data(), q.size(), 5'001'000,
        [&](const CanonicalEnvelope& env) { out.push_back(env); });

    assert(count == 1);
    assert(out[0].header.msg_type == MsgType::OptionQuote);
    assert(out[0].header.asset_class == AssetClass::Option);
    assert(out[0].header.instrument_id == 777);
    assert(out[0].header.venue_seq == 10);
    const auto payload = out[0].get_payload<OptionQuotePayload>();
    assert(payload.bid_price_ns == 2'500'000'000LL);
    assert(payload.ask_price_ns == 2'600'000'000LL);
    assert(payload.bid_size == 15);
    assert(payload.ask_size == 20);
    assert(payload.implied_vol_bps == 2450);
    assert(payload.delta_bps == 5200);
}

void test_itch_unsupported_message_no_false_gap() {
    // 1. Unsupported message ('Z') between two Adds must not trigger a false gap.
    {
        Itch50Adapter<1024> itch(/*venue_id=*/1, /*initial_seq=*/1);
        FeedSessionDriver driver(itch);
        MockSink sink;
        MockReplay replay;
        MarketDataPlatform<2, 64, 64, 4, 1> platform(sink, replay, /*venue_id=*/1, /*hot_threshold=*/100);

        auto m1 = encode_itch_add(42, 1'000'000, 1001, 'B', 100, 1'500'000);
        auto m2 = encode_itch_unknown(10);
        auto m3 = encode_itch_add(42, 1'001'000, 1002, 'B', 200, 1'501'000);

        std::vector<std::byte> datagram;
        datagram.insert(datagram.end(), m1.begin(), m1.end());
        datagram.insert(datagram.end(), m2.begin(), m2.end());
        datagram.insert(datagram.end(), m3.begin(), m3.end());

        (void)driver.process_datagram(
            datagram.data(), datagram.size(), 1'002'000,
            [&](const CanonicalEnvelope& env) {
                platform.on_feed_packet(env, kFlagLineA, 1'003'000);
            },
            [&](std::uint64_t skipped_seq) {
                platform.on_skipped_sequence(skipped_seq, kFlagLineA);
            });

        assert(platform.arbitrator().gaps_detected() == 0);
        assert(replay.requests == 0);
    }

    // 2. ITCH Delete ('D') between two Adds: zero gaps, zero replay requests, and book updated.
    {
        Itch50Adapter<1024> itch(/*venue_id=*/1, /*initial_seq=*/1);
        FeedSessionDriver driver(itch);
        MockSink sink;
        MockReplay replay;
        MarketDataPlatform<2, 64, 64, 4, 1> platform(sink, replay, /*venue_id=*/1, /*hot_threshold=*/100);

        auto m1 = encode_itch_add(42, 1'000'000, 2001, 'B', 100, 1'500'000);
        auto m2 = encode_itch_delete(42, 1'000'500, 2001);
        auto m3 = encode_itch_add(42, 1'001'000, 2002, 'B', 50, 1'510'000);

        std::vector<std::byte> datagram;
        datagram.insert(datagram.end(), m1.begin(), m1.end());
        datagram.insert(datagram.end(), m2.begin(), m2.end());
        datagram.insert(datagram.end(), m3.begin(), m3.end());

        (void)driver.process_datagram(
            datagram.data(), datagram.size(), 1'002'000,
            [&](const CanonicalEnvelope& env) {
                platform.on_feed_packet(env, kFlagLineA, 1'003'000);
            },
            [&](std::uint64_t skipped_seq) {
                platform.on_skipped_sequence(skipped_seq, kFlagLineA);
            });

        assert(platform.arbitrator().gaps_detected() == 0);
        assert(replay.requests == 0);

        CanonicalEnvelope snap_env{};
        OrderBookL2<5> snap_book{};
        assert(platform.read_book_snapshot(42, 3, snap_env, snap_book));
        assert(snap_book.bid_levels == 1);
        assert(snap_book.bids[0].price_ns == 151'000'000'000LL);
        assert(snap_book.bids[0].size == 50);
    }
}

void test_itch_replace_updates_book() {
    Itch50Adapter<1024> itch(/*venue_id=*/1, /*initial_seq=*/1);
    FeedSessionDriver driver(itch);
    MockSink sink;
    MockReplay replay;
    MarketDataPlatform<2, 64, 64, 4, 1> platform(sink, replay, /*venue_id=*/1, /*hot_threshold=*/100);

    // 1. Add 500 @ 100.00 (price_1e4 = 1'000'000 -> 100'000'000'000 ns), replace to 101.00 with 500 shares.
    auto a1 = encode_itch_add(42, 1'000'000, 3001, 'B', 500, 1'000'000);
    auto u1 = encode_itch_replace(42, 1'001'000, 3001, 3002, 500, 1'010'000);
    std::vector<std::byte> d1;
    d1.insert(d1.end(), a1.begin(), a1.end());
    d1.insert(d1.end(), u1.begin(), u1.end());
    (void)driver.process_datagram(
        d1.data(), d1.size(), 1'002'000,
        [&](const CanonicalEnvelope& env) { platform.on_feed_packet(env, kFlagLineA, 1'003'000); },
        [&](std::uint64_t skipped_seq) { platform.on_skipped_sequence(skipped_seq, kFlagLineA); });

    CanonicalEnvelope snap_env{};
    OrderBookL2<5> snap_book{};
    assert(platform.read_book_snapshot(42, 3, snap_env, snap_book));
    assert(snap_book.bid_levels == 1);
    assert(snap_book.bids[0].price_ns == 101'000'000'000LL);
    assert(snap_book.bids[0].size == 500);

    // 2. Replace at the same price level (101.00): 500 -> 300 shares.
    auto u2 = encode_itch_replace(42, 1'004'000, 3002, 3003, 300, 1'010'000);
    (void)driver.process_datagram(
        u2.data(), u2.size(), 1'005'000,
        [&](const CanonicalEnvelope& env) { platform.on_feed_packet(env, kFlagLineA, 1'006'000); },
        [&](std::uint64_t skipped_seq) { platform.on_skipped_sequence(skipped_seq, kFlagLineA); });

    assert(platform.read_book_snapshot(42, 3, snap_env, snap_book));
    assert(snap_book.bid_levels == 1);
    assert(snap_book.bids[0].price_ns == 101'000'000'000LL);
    assert(snap_book.bids[0].size == 300);

    // 3. Replace of an unknown order (9999) must not corrupt the book or trigger a gap.
    auto u_unk = encode_itch_replace(42, 1'007'000, 9999, 9998, 777, 1'050'000);
    (void)driver.process_datagram(
        u_unk.data(), u_unk.size(), 1'008'000,
        [&](const CanonicalEnvelope& env) { platform.on_feed_packet(env, kFlagLineA, 1'009'000); },
        [&](std::uint64_t skipped_seq) { platform.on_skipped_sequence(skipped_seq, kFlagLineA); });

    assert(platform.arbitrator().gaps_detected() == 0);
    assert(platform.read_book_snapshot(42, 3, snap_env, snap_book));
    assert(snap_book.bid_levels == 1);
    assert(snap_book.bids[0].price_ns == 101'000'000'000LL);
    assert(snap_book.bids[0].size == 300);

    // 4. Replace that moves an order outside the 5-level depth.
    // Fill 5 bid levels: 105, 104, 103, 102, 101 (already have 101@300). Add another order at 105,
    // then replace one of the 105 orders down to 99 (outside top 5).
    auto b102 = encode_itch_add(42, 1'010'000, 3010, 'B', 100, 1'020'000);
    auto b103 = encode_itch_add(42, 1'011'000, 3011, 'B', 100, 1'030'000);
    auto b104 = encode_itch_add(42, 1'012'000, 3012, 'B', 100, 1'040'000);
    auto b105a = encode_itch_add(42, 1'013'000, 3013, 'B', 100, 1'050'000);
    auto b105b = encode_itch_add(42, 1'014'000, 3014, 'B', 200, 1'050'000);
    auto u_deep = encode_itch_replace(42, 1'015'000, 3014, 3015, 200, 990'000);
    std::vector<std::byte> d4;
    for (const auto& m : {b102, b103, b104, b105a, b105b, u_deep}) {
        d4.insert(d4.end(), m.begin(), m.end());
    }
    (void)driver.process_datagram(
        d4.data(), d4.size(), 1'016'000,
        [&](const CanonicalEnvelope& env) { platform.on_feed_packet(env, kFlagLineA, 1'017'000); },
        [&](std::uint64_t skipped_seq) { platform.on_skipped_sequence(skipped_seq, kFlagLineA); });

    assert(platform.read_book_snapshot(42, 3, snap_env, snap_book));
    assert(snap_book.bid_levels == 5);
    assert(snap_book.bids[0].price_ns == 105'000'000'000LL);
    assert(snap_book.bids[0].size == 100);  // 200 removed from 105, 100 remains
    assert(snap_book.bids[4].price_ns == 101'000'000'000LL);  // 99 is outside top 5
}

void test_itch_order_table_churn_and_unknown_order() {
    // 1. 100,000 add/cancel cycles on a 4096-slot table, then execute on a fresh order.
    Itch50Adapter<4096> itch(/*venue_id=*/1, /*initial_seq=*/1);
    for (std::uint64_t i = 1; i <= 100'000; ++i) {
        auto add = encode_itch_add(42, 1'000'000 + i, i, 'B', 100, 1'500'000);
        const auto r1 = itch.decode_next(add.data(), add.size(), 2'000'000);
        assert(r1.status == DecodeStatus::Ok);

        auto cancel = encode_itch_delete(42, 1'000'000 + i, i);
        const auto r2 = itch.decode_next(cancel.data(), cancel.size(), 2'000'000);
        assert(r2.status == DecodeStatus::Ok);
    }

    auto fresh_add = encode_itch_add(42, 3'000'000, 999'999, 'B', 100, 1'234'500);
    const auto ra = itch.decode_next(fresh_add.data(), fresh_add.size(), 3'000'000);
    assert(ra.status == DecodeStatus::Ok);

    auto fresh_exec = encode_itch_exec(42, 3'001'000, 999'999, 50);
    const auto re = itch.decode_next(fresh_exec.data(), fresh_exec.size(), 3'001'000);
    assert(re.status == DecodeStatus::Ok);
    const auto exec_payload = re.envelope.get_payload<EquityL3Payload>();
    assert(exec_payload.price_ns == 123'450'000'000LL);

    // 2. Execute on an unknown order must increment unknown_order_count and never emit price 0.
    FeedSessionDriver driver(itch);
    auto unk_exec = encode_itch_exec(42, 3'002'000, 777'777'777, 10);
    std::size_t emitted = 0;
    (void)driver.process_datagram(
        unk_exec.data(), unk_exec.size(), 3'002'000,
        [&](const CanonicalEnvelope&) { ++emitted; });
    assert(emitted == 0);
    assert(itch.unknown_order_count() == 1);
    assert(driver.metrics().unknown_orders == 1);

    // 3. Full table on insert increments table_full_count and flags the envelope without overwriting.
    Itch50Adapter<4> small_itch(/*venue_id=*/1, /*initial_seq=*/1);
    for (std::uint64_t i = 1; i <= 4; ++i) {
        auto a = encode_itch_add(42, 1'000'000, i, 'B', 100, 1'000'000);
        assert(small_itch.decode_next(a.data(), a.size(), 1'000'000).status == DecodeStatus::Ok);
    }
    auto a5 = encode_itch_add(42, 1'000'000, 5, 'B', 100, 1'010'000);
    const auto r5 = small_itch.decode_next(a5.data(), a5.size(), 1'000'000);
    assert(r5.status == DecodeStatus::Ok);
    assert((r5.envelope.header.flags & kFlagStale) != 0);
    assert(small_itch.table_full_count() == 1);
}

}  // namespace

int main() {
    test_itch_adapter_and_platform_integration();
    test_itch_delete_and_replace_update_book();
    test_itch_order_table_reuses_terminal_slots();
    test_itch_attributed_add_and_execution_with_price();
    test_mdp3_adapter();
    test_itch_unsupported_message_no_false_gap();
    test_itch_replace_updates_book();
    test_itch_order_table_churn_and_unknown_order();
    std::cout << "All C++20 venue protocol adapter checks passed!\n";
    return 0;
}
