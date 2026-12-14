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

std::vector<std::byte> encode_itch_unknown(std::uint16_t len) {
    std::vector<std::byte> msg(2 + len, std::byte{0});
    write_be16(msg, 0, len);
    msg[2] = static_cast<std::byte>('Z');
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

}  // namespace

int main() {
    test_itch_adapter_and_platform_integration();
    test_mdp3_adapter();
    test_itch_unsupported_message_no_false_gap();
    std::cout << "All C++20 venue protocol adapter checks passed!\n";
    return 0;
}
