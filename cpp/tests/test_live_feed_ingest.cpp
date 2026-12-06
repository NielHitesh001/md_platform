#include "itch_adapter.hpp"
#include "live_feed_ingest.hpp"

#include <arpa/inet.h>
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <iostream>
#include <memory>
#include <netinet/in.h>
#include <sys/socket.h>
#include <thread>
#include <unistd.h>
#include <vector>

using namespace md::adapters;
using namespace md::hotpath;
using namespace md::archive;
using namespace md::recovery;
using namespace md::platform;
using namespace md::ingest;

namespace {

class NullSink final : public IObjectSink {
public:
    bool put_segment(std::uint64_t, const std::byte*, std::size_t) noexcept override {
        return true;
    }
};

class RecordingReplay final : public IReplayClient {
public:
    bool request_replay(const ReplayRequest& req) noexcept override {
        ++requests;
        last_req = req;
        return true;
    }
    std::uint64_t requests{0};
    ReplayRequest last_req{};
};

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

std::vector<std::byte> wrap_moldudp64(std::uint64_t seq, const std::vector<std::byte>& itch_msg) {
    std::vector<std::byte> pkt(20 + itch_msg.size(), std::byte{0});
    std::memcpy(pkt.data(), "NASDAQTEST", 10);
    write_be64(pkt, 10, seq);
    write_be16(pkt, 18, 1);
    std::memcpy(pkt.data() + 20, itch_msg.data(), itch_msg.size());
    return pkt;
}

// 1. Real POSIX UDP loopback socket -> LiveFeedIngestor -> Itch50Adapter -> MarketDataPlatform.
void test_real_udp_loopback_ingest() {
    UdpDatagramSource udp_rx(kFlagLineA);
    assert(udp_rx.bind_udp("127.0.0.1", 0));
    const std::uint16_t port = udp_rx.bound_port();
    assert(port != 0);

    NullSink sink;
    RecordingReplay replay;
    using PlatformT = MarketDataPlatform<2, 128, 128, 16, 1>;
    auto platform = std::make_unique<PlatformT>(sink, replay, /*venue_id=*/1, /*hot_threshold=*/10'000);

    Itch50Adapter<256> itch(/*venue_id=*/1, /*initial_seq=*/1);
    LiveFeedIngestor<PlatformT> ingestor(udp_rx, itch, *platform);

    // Send 2 ITCH Add messages inside a single real UDP datagram over 127.0.0.1.
    const int tx_fd = ::socket(AF_INET, SOCK_DGRAM, 0);
    assert(tx_fd >= 0);

    auto m1 = encode_itch_add(/*locate=*/77, /*ts_ns=*/10'000, /*order_ref=*/1001, 'B', 200, 1500000);
    auto m2 = encode_itch_add(/*locate=*/77, /*ts_ns=*/11'000, /*order_ref=*/1002, 'S', 100, 1500500);
    std::vector<std::byte> datagram;
    datagram.insert(datagram.end(), m1.begin(), m1.end());
    datagram.insert(datagram.end(), m2.begin(), m2.end());

    sockaddr_in dst{};
    dst.sin_family = AF_INET;
    dst.sin_port = htons(port);
    assert(::inet_pton(AF_INET, "127.0.0.1", &dst.sin_addr) == 1);

    const ssize_t sent = ::sendto(
        tx_fd, datagram.data(), datagram.size(), 0, reinterpret_cast<const sockaddr*>(&dst), sizeof(dst));
    assert(sent == static_cast<ssize_t>(datagram.size()));
    ::close(tx_fd);

    std::size_t n = 0;
    for (int tries = 0; tries < 1000 && n == 0; ++tries) {
        n = ingestor.poll_batch(/*max_datagrams=*/8, /*now_ns=*/2'000'000);
        if (n == 0) std::this_thread::yield();
    }
    assert(n == 2);
    assert(ingestor.stats().datagrams_received == 1);
    assert(ingestor.stats().envelopes_forwarded == 2);
    assert(ingestor.adapter_metrics().messages_decoded == 2);

    std::vector<CanonicalEnvelope> m2m;
    for (std::size_t p = 0; p < PlatformT::kTotalPartitions; ++p) {
        platform->poll_distribution(p, 2'000'500, [&](const CanonicalEnvelope& e) { m2m.push_back(e); });
    }
    assert(m2m.size() == 2);
    assert(m2m[0].header.instrument_id == 77);
    assert(m2m[0].header.venue_seq == 1);
    assert(m2m[1].header.venue_seq == 2);
    assert(replay.requests == 0);
}

// 2. Recorded MoldUDP64 feed with packet loss simulation, gap detection, and recovery.
void test_recorded_feed_packet_loss_and_recovery() {
    RecordedDatagramSource<16, 256> recorded;
    for (std::uint64_t seq = 1; seq <= 5; ++seq) {
        auto itch_msg = encode_itch_add(
            /*locate=*/88, /*ts_ns=*/seq * 1000, /*order_ref=*/2000 + seq, 'B', 100, 1000000);
        auto mold_pkt = wrap_moldudp64(seq, itch_msg);
        assert(recorded.push_packet(mold_pkt.data(), mold_pkt.size(), kFlagLineA, seq * 1000));
    }
    // Simulate packet #3 (seq 3) dropped on the network.
    recorded.set_drop_index(3);

    NullSink sink;
    RecordingReplay replay;
    using PlatformT = MarketDataPlatform<2, 128, 128, 16, 1>;
    auto platform = std::make_unique<PlatformT>(sink, replay, /*venue_id=*/1, /*hot_threshold=*/10'000);

    Itch50Adapter<256> itch(/*venue_id=*/1, /*initial_seq=*/1);
    LiveFeedIngestor<PlatformT> ingestor(recorded, itch, *platform);

    const std::size_t n = ingestor.poll_moldudp64_batch(16, itch, /*now_ns=*/5'000'000);
    assert(n == 4);  // seqs 1, 2, 4, 5
    assert(recorded.dropped_count() == 1);
    assert(replay.requests == 1);
    assert(replay.last_req.from_seq == 3);
    assert(replay.last_req.to_seq == 3);
    assert(platform->recovery_tracker().is_stale(88));

    // Reconcile out-of-band replay for instrument 88.
    CanonicalEnvelope rec_env{};
    rec_env.header.msg_type = MsgType::EquityL3;
    rec_env.header.asset_class = AssetClass::Equity;
    rec_env.header.instrument_id = 88;
    rec_env.header.venue_seq = 5;
    platform->on_recovery_reconciled(rec_env, 5'001'000);
    assert(!platform->recovery_tracker().is_stale(88));

    std::vector<CanonicalEnvelope> m2m;
    for (std::size_t p = 0; p < PlatformT::kTotalPartitions; ++p) {
        platform->poll_distribution(p, 5'002'000, [&](const CanonicalEnvelope& e) { m2m.push_back(e); });
    }
    // seq 1, seq 2, GapNotice(4), seq 4(stale), seq 5(stale), seq 5(recovered) = 6
    assert(m2m.size() == 6);
    assert(m2m[2].header.msg_type == MsgType::GapNotice);
    assert((m2m[3].header.flags & kFlagStale) != 0);
    assert((m2m[5].header.flags & kFlagRecovered) != 0);
}

}  // namespace

int main() {
    test_real_udp_loopback_ingest();
    test_recorded_feed_packet_loss_and_recovery();
    std::cout << "All C++20 live feed integration checks passed!\n";
    return 0;
}
