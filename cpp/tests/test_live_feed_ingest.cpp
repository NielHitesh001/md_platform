#include "itch_adapter.hpp"
#include "live_feed_ingest.hpp"

#include <arpa/inet.h>
#include <cassert>
#include <chrono>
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

std::vector<std::byte> wrap_moldudp64(std::uint64_t seq,
                                      std::uint16_t msg_count,
                                      const std::vector<std::byte>& payload,
                                      const char* session = "NASDAQTEST") {
    std::vector<std::byte> pkt(20 + payload.size(), std::byte{0});
    std::memcpy(pkt.data(), session, 10);
    write_be64(pkt, 10, seq);
    write_be16(pkt, 18, msg_count);
    if (!payload.empty()) {
        std::memcpy(pkt.data() + 20, payload.data(), payload.size());
    }
    return pkt;
}

void test_session_rollover_resets_arbitration() {
    RecordedDatagramSource<4, 256> src;
    const auto msg1 = encode_itch_add(10, 1'000, 6001, 'B', 100, 1000000);
    const auto msg2 = encode_itch_add(10, 2'000, 6002, 'B', 100, 1000000);
    const auto first = wrap_moldudp64(100, 1, msg1, "NASDAQTEST");
    const auto rollover = wrap_moldudp64(1, 1, msg2, "NASDAQNEW ");
    assert(src.push_packet(first.data(), first.size(), kFlagLineA, 1'000));
    assert(src.push_packet(rollover.data(), rollover.size(), kFlagLineA, 2'000));

    NullSink sink;
    RecordingReplay replay;
    using PlatformT = MarketDataPlatform<2, 32, 64, 4, 1>;
    PlatformT platform(sink, replay, 1, 10'000);
    Itch50Adapter<32> itch(1, 1);
    LiveFeedIngestor<PlatformT> ingestor(src, itch, platform);
    assert(ingestor.poll_moldudp64_batch(4, itch, 3'000'000) == 2);
    assert(platform.telemetry().sequence_gaps == 0);
    assert(replay.requests == 0);
}

// 1. Real POSIX UDP loopback socket -> LiveFeedIngestor -> Itch50Adapter -> MarketDataPlatform.
void test_real_udp_loopback_ingest() {
    UdpDatagramSource udp_rx(kFlagLineA);
    assert(udp_rx.bind_udp("127.0.0.1", 0, nullptr, 262144));
    assert(udp_rx.effective_rcvbuf_bytes() > 0);
    const std::uint16_t port = udp_rx.bound_port();
    assert(port != 0);

    NullSink sink;
    RecordingReplay replay;
    using PlatformT = MarketDataPlatform<2, 128, 128, 16, 1>;
    auto platform = std::make_unique<PlatformT>(sink, replay, /*venue_id=*/1, /*hot_threshold=*/10'000);

    Itch50Adapter<256> itch(/*venue_id=*/1, /*initial_seq=*/1);
    LiveFeedIngestor<PlatformT> ingestor(udp_rx, itch, *platform);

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
    assert(ingestor.stats().packets_received == 1);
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
        auto mold_pkt = wrap_moldudp64(seq, 1, itch_msg);
        assert(recorded.push_packet(mold_pkt.data(), mold_pkt.size(), kFlagLineA, seq * 1000));
    }
    recorded.set_drop_index(3);

    NullSink sink;
    RecordingReplay replay;
    using PlatformT = MarketDataPlatform<2, 128, 128, 16, 1>;
    auto platform = std::make_unique<PlatformT>(sink, replay, /*venue_id=*/1, /*hot_threshold=*/10'000);

    Itch50Adapter<256> itch(/*venue_id=*/1, /*initial_seq=*/1);
    LiveFeedIngestor<PlatformT> ingestor(recorded, itch, *platform);

    const std::size_t n = ingestor.poll_moldudp64_batch(16, itch, /*now_ns=*/5'000'000);
    const auto reorder_poll_ns = static_cast<std::uint64_t>(
        std::chrono::duration_cast<std::chrono::nanoseconds>(
            std::chrono::steady_clock::now().time_since_epoch())
            .count()) + 2'000'000;
    platform->poll_pending_reorder(reorder_poll_ns);
    assert(n == 4);
    assert(recorded.dropped_count() == 1);
    assert(replay.requests == 1);
    assert(replay.last_req.from_seq == 3);
    assert(replay.last_req.to_seq == 3);
    assert(platform->recovery_tracker().is_stale(88));

    CanonicalEnvelope rec_env{};
    rec_env.header.msg_type = MsgType::EquityL3;
    rec_env.header.asset_class = AssetClass::Equity;
    rec_env.header.instrument_id = 88;
    rec_env.header.venue_seq = 2;
    platform->on_recovery_reconciled(rec_env, 5'001'000);
    assert(platform->poll_recovery_updates() == 0);
    assert(platform->recovery_tracker().is_stale(88));

    rec_env.header.venue_seq = 5;
    platform->on_recovery_reconciled(rec_env, 5'001'000);
    assert(platform->poll_recovery_updates() == 1);
    assert(!platform->recovery_tracker().is_stale(88));

    std::vector<CanonicalEnvelope> m2m;
    for (std::size_t p = 0; p < PlatformT::kTotalPartitions; ++p) {
        platform->poll_distribution(p, 5'002'000, [&](const CanonicalEnvelope& e) { m2m.push_back(e); });
    }
    assert(m2m.size() == 6);
    assert(m2m[2].header.msg_type == MsgType::GapNotice);
    assert((m2m[3].header.flags & kFlagStale) != 0);
    assert((m2m[5].header.flags & kFlagRecovered) != 0);
}

// 3. Socket error context surfacing & SO_RCVBUF readback.
void test_socket_error_handling_and_rcvbuf() {
    UdpDatagramSource bad_ip;
    assert(!bad_ip.bind_udp("999.999.999.999", 0));
    assert(bad_ip.last_error_code() != 0);
    assert(std::strlen(bad_ip.last_error_message()) > 0);

    UdpDatagramSource bad_mcast;
    assert(!bad_mcast.bind_udp("127.0.0.1", 0, "not-an-ip"));
    assert(bad_mcast.last_error_code() != 0);
    assert(std::strlen(bad_mcast.last_error_message()) > 0);

    UdpDatagramSource s1;
    assert(s1.bind_udp("127.0.0.1", 0, nullptr, 131072));
    assert(s1.effective_rcvbuf_bytes() > 0);
    assert(s1.last_error_code() == 0);
}

// 4. MoldUDP64 framing validation: malformed, heartbeat, end-of-session.
void test_moldudp64_framing_robustness() {
    RecordedDatagramSource<16, 256> src;

    // (a) Truncated header (< 20 bytes)
    std::array<std::byte, 12> tiny{};
    assert(src.push_packet(tiny.data(), tiny.size(), kFlagLineA, 100));

    // (b) Heartbeat (msg_count == 0)
    auto hb = wrap_moldudp64(1, 0, {});
    assert(src.push_packet(hb.data(), hb.size(), kFlagLineA, 200));

    // (c) Mismatched msg_count (claims 2 messages, only 1 present)
    auto m1 = encode_itch_add(10, 300, 5001, 'B', 100, 1000000);
    auto bad_cnt = wrap_moldudp64(1, 2, m1);
    assert(src.push_packet(bad_cnt.data(), bad_cnt.size(), kFlagLineA, 300));

    // (d) Valid packet (msg_count == 1)
    auto good = wrap_moldudp64(1, 1, m1);
    assert(src.push_packet(good.data(), good.size(), kFlagLineA, 400));

    // (e) End-of-session (msg_count == 0xFFFF)
    auto eos = wrap_moldudp64(2, 0xFFFFU, {});
    assert(src.push_packet(eos.data(), eos.size(), kFlagLineA, 500));

    NullSink sink;
    RecordingReplay replay;
    using PlatformT = MarketDataPlatform<2, 128, 128, 16, 1>;
    auto platform = std::make_unique<PlatformT>(sink, replay, 1, 10'000);
    Itch50Adapter<256> itch(1, 1);
    LiveFeedIngestor<PlatformT> ingestor(src, itch, *platform);

    const std::size_t n = ingestor.poll_moldudp64_batch(16, itch, 1'000'000);
    assert(n == 1);
    assert(ingestor.stats().packets_received == 5);
    assert(ingestor.stats().parse_errors == 2);
    assert(ingestor.stats().heartbeats_received == 1);
    assert(ingestor.stats().end_of_session_received == 1);
    assert(ingestor.end_of_session());
}

// 5. Clean wakeup/shutdown of blocking poll loop without busy-waiting.
void test_clean_shutdown_wakeup() {
    UdpDatagramSource udp_rx(kFlagLineA);
    assert(udp_rx.bind_udp("127.0.0.1", 0));

    NullSink sink;
    RecordingReplay replay;
    using PlatformT = MarketDataPlatform<2, 128, 128, 16, 1>;
    auto platform = std::make_unique<PlatformT>(sink, replay, 1, 10'000);
    Itch50Adapter<256> itch(1, 1);
    LiveFeedIngestor<PlatformT> ingestor(udp_rx, itch, *platform);

    std::thread worker([&]() {
        ingestor.run_moldudp64_loop(udp_rx, itch, 32, /*poll_timeout_ms=*/5000);
    });

    std::this_thread::sleep_for(std::chrono::milliseconds(20));
    const auto t0 = std::chrono::steady_clock::now();
    udp_rx.request_stop();
    worker.join();
    const auto elapsed_ms =
        std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - t0)
            .count();
    assert(elapsed_ms < 500);
}

// 6. Deterministic seeded random-loss, burst-loss, and reorder/duplicate simulation.
void test_deterministic_loss_patterns() {
    auto run_with_seed = [](const LossSimulationConfig& cfg) {
        RecordedDatagramSource<128, 128> src;
        for (std::uint64_t seq = 1; seq <= 100; ++seq) {
            auto msg = encode_itch_add(50, seq * 100, 3000 + seq, 'B', 10, 100000);
            auto pkt = wrap_moldudp64(seq, 1, msg);
            assert(src.push_packet(pkt.data(), pkt.size(), kFlagLineA, seq * 100));
        }
        src.set_loss_config(cfg);

        std::vector<std::uint64_t> seqs;
        std::array<std::byte, 256> buf{};
        DatagramPacket pkt{};
        while (src.poll_datagram(buf.data(), buf.size(), pkt)) {
            MoldUdp64Header hdr{};
            assert(parse_moldudp64_header(pkt.data, pkt.size, hdr));
            seqs.push_back(hdr.sequence);
        }
        return std::tuple{seqs, src.dropped_count(), src.duplicated_count(), src.reordered_count()};
    };

    LossSimulationConfig rand_cfg{};
    rand_cfg.random_loss_prob = 0.10;
    rand_cfg.seed = 42;
    auto [s1, d1, dup1, reo1] = run_with_seed(rand_cfg);
    auto [s2, d2, dup2, reo2] = run_with_seed(rand_cfg);
    assert(s1 == s2 && d1 == d2 && d1 > 0);

    LossSimulationConfig burst_cfg{};
    burst_cfg.burst_length = 4;
    burst_cfg.burst_gap = 16;
    auto [sb, db, dupb, reob] = run_with_seed(burst_cfg);
    assert(db == 20);  // 5 cycles of 20 packets * 4 dropped per cycle
    assert(sb.size() == 80);

    LossSimulationConfig chaos_cfg{};
    chaos_cfg.random_loss_prob = 0.05;
    chaos_cfg.reorder_prob = 0.10;
    chaos_cfg.duplicate_prob = 0.10;
    chaos_cfg.seed = 1337;
    auto [sc1, dc1, dupc1, reoc1] = run_with_seed(chaos_cfg);
    auto [sc2, dc2, dupc2, reoc2] = run_with_seed(chaos_cfg);
    assert(sc1 == sc2 && dupc1 == dupc2 && reoc1 == reoc2);
    assert(dupc1 > 0 && reoc1 > 0);
}

// 7. Sustained UDP loopback with real MoldUDP64 retransmission client & mock replay server.
void test_sustained_udp_loopback_with_replay_recovery() {
    // Mock MoldUDP64 UDP replay server.
    const int srv_fd = ::socket(AF_INET, SOCK_DGRAM, 0);
    assert(srv_fd >= 0);
    sockaddr_in srv_addr{};
    srv_addr.sin_family = AF_INET;
    srv_addr.sin_port = htons(0);
    assert(::inet_pton(AF_INET, "127.0.0.1", &srv_addr.sin_addr) == 1);
    assert(::bind(srv_fd, reinterpret_cast<const sockaddr*>(&srv_addr), sizeof(srv_addr)) == 0);
    socklen_t slen = sizeof(srv_addr);
    assert(::getsockname(srv_fd, reinterpret_cast<sockaddr*>(&srv_addr), &slen) == 0);
    const std::uint16_t srv_port = ntohs(srv_addr.sin_port);
    const int sfl = ::fcntl(srv_fd, F_GETFL, 0);
    assert(sfl >= 0 && ::fcntl(srv_fd, F_SETFL, sfl | O_NONBLOCK) == 0);

    UdpDatagramSource udp_rx(kFlagLineA);
    assert(udp_rx.bind_udp("127.0.0.1", 0, nullptr, 524288));
    const std::uint16_t rx_port = udp_rx.bound_port();

    UdpMoldReplayClient replay_client;
    assert(replay_client.connect_udp("127.0.0.1", srv_port, "NASDAQTEST"));

    NullSink sink;
    using PlatformT = MarketDataPlatform<2, 4096, 256, 64, 1>;
    auto platform = std::make_unique<PlatformT>(sink, replay_client, /*venue_id=*/1, /*hot_threshold=*/50'000);

    Itch50Adapter<1024> itch(/*venue_id=*/1, /*initial_seq=*/1);
    LiveFeedIngestor<PlatformT> ingestor(udp_rx, itch, *platform);

    // Prepare 1000 MoldUDP64 packets and apply deterministic burst + random loss on sender side.
    constexpr std::uint64_t kTotalPkts = 1000;
    RecordedDatagramSource<kTotalPkts, 128> sender_sim;
    for (std::uint64_t seq = 1; seq <= kTotalPkts; ++seq) {
        const std::uint16_t locate = static_cast<std::uint16_t>(1 + (seq % 10));
        auto msg = encode_itch_add(locate, seq * 1000, 10'000 + seq, 'B', 100, 1500000);
        auto pkt = wrap_moldudp64(seq, 1, msg);
        assert(sender_sim.push_packet(pkt.data(), pkt.size(), kFlagLineA, seq * 1000));
    }
    LossSimulationConfig loss_cfg{};
    loss_cfg.random_loss_prob = 0.01;
    loss_cfg.burst_length = 3;
    loss_cfg.burst_gap = 250;
    loss_cfg.seed = 2026;
    sender_sim.set_loss_config(loss_cfg);

    const int tx_fd = ::socket(AF_INET, SOCK_DGRAM, 0);
    assert(tx_fd >= 0);
    sockaddr_in dst{};
    dst.sin_family = AF_INET;
    dst.sin_port = htons(rx_port);
    assert(::inet_pton(AF_INET, "127.0.0.1", &dst.sin_addr) == 1);

    std::atomic<bool> stop_srv{false};
    std::uint64_t srv_requests_handled = 0;
    std::thread replay_srv([&]() {
        std::array<std::byte, 64> req_buf{};
        while (!stop_srv.load(std::memory_order_acquire)) {
            sockaddr_in cli{};
            socklen_t clen = sizeof(cli);
            const ssize_t r = ::recvfrom(
                srv_fd, req_buf.data(), req_buf.size(), 0, reinterpret_cast<sockaddr*>(&cli), &clen);
            if (r == 20) {
                ++srv_requests_handled;
                // Reconcile all potentially stale instruments in the test range [1..10].
                for (std::uint16_t loc = 1; loc <= 10; ++loc) {
                    if (platform->recovery_tracker().is_stale(loc)) {
                        CanonicalEnvelope rec{};
                        rec.header.msg_type = MsgType::EquityL3;
                        rec.header.asset_class = AssetClass::Equity;
                        rec.header.instrument_id = loc;
                        rec.header.venue_seq = kTotalPkts;
                        platform->on_recovery_reconciled(rec, 999'000'000ULL);
                    }
                }
            } else {
                std::this_thread::sleep_for(std::chrono::microseconds(200));
            }
        }
    });

    const auto t_start = std::chrono::steady_clock::now();
    std::array<std::byte, 256> sbuf{};
    DatagramPacket spkt{};
    std::uint64_t sent_count = 0;
    while (sender_sim.poll_datagram(sbuf.data(), sbuf.size(), spkt)) {
        const ssize_t s = ::sendto(
            tx_fd, spkt.data, spkt.size, 0, reinterpret_cast<const sockaddr*>(&dst), sizeof(dst));
        assert(s == static_cast<ssize_t>(spkt.size));
        ++sent_count;
        if ((sent_count % 32) == 0) {
            (void)ingestor.poll_moldudp64_batch(64, itch, sent_count * 1000);
            (void)platform->poll_recovery_updates();
            for (std::size_t p = 0; p < PlatformT::kTotalPartitions; ++p) {
                platform->poll_distribution(p, sent_count * 1000, [](const CanonicalEnvelope&) {});
            }
            std::this_thread::sleep_for(std::chrono::microseconds(50));
        }
    }

    // Drain remaining UDP packets.
    for (int tries = 0; tries < 200 && ingestor.stats().packets_received < sent_count; ++tries) {
        (void)ingestor.poll_moldudp64_batch(64, itch, 900'000'000ULL);
        (void)platform->poll_recovery_updates();
        for (std::size_t p = 0; p < PlatformT::kTotalPartitions; ++p) {
            platform->poll_distribution(p, 900'000'000ULL, [](const CanonicalEnvelope&) {});
        }
        std::this_thread::sleep_for(std::chrono::microseconds(200));
    }

    // Wait briefly for replay server to process all retransmission requests.
    for (int tries = 0; tries < 100; ++tries) {
        (void)platform->poll_recovery_updates();
        bool any_stale = false;
        for (std::uint16_t loc = 1; loc <= 10; ++loc) {
            if (platform->recovery_tracker().is_stale(loc)) any_stale = true;
        }
        if (!any_stale) break;
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    const auto elapsed_us =
        std::chrono::duration_cast<std::chrono::microseconds>(std::chrono::steady_clock::now() - t_start)
            .count();

    stop_srv.store(true, std::memory_order_release);
    replay_srv.join();
    ::close(tx_fd);
    ::close(srv_fd);
    ingestor.sync_udp_stats(udp_rx);

    assert(ingestor.stats().packets_received == sent_count);
    assert(sender_sim.dropped_count() > 0);
    assert(replay_client.requests_sent() > 0);
    assert(srv_requests_handled > 0);
    for (std::uint16_t loc = 1; loc <= 10; ++loc) {
        assert(!platform->recovery_tracker().is_stale(loc));
    }

    std::cout << "[WS1 Loopback+Recovery] total=" << kTotalPkts
              << " sent=" << sent_count
              << " dropped_sim=" << sender_sim.dropped_count()
              << " recv=" << ingestor.stats().packets_received
              << " bytes=" << ingestor.stats().bytes_received
              << " replay_reqs=" << replay_client.requests_sent()
              << " srv_handled=" << srv_requests_handled
              << " elapsed_us=" << elapsed_us
              << " os_drop_supported=" << (UdpDatagramSource::os_drop_counter_supported() ? "true" : "false")
              << "\n";
}

void test_udp_real_ingest_timestamps_and_plausible_latency() {
    UdpDatagramSource udp_rx(kFlagLineA);
    assert(udp_rx.bind_udp("127.0.0.1", 0, nullptr, 65536));
    const std::uint16_t rx_port = udp_rx.bound_port();

    const int tx_fd = ::socket(AF_INET, SOCK_DGRAM, 0);
    assert(tx_fd >= 0);
    sockaddr_in dst{};
    dst.sin_family = AF_INET;
    dst.sin_port = htons(rx_port);
    assert(::inet_pton(AF_INET, "127.0.0.1", &dst.sin_addr) == 1);

    auto realtime_ns = []() -> std::uint64_t {
        timespec ts{};
        assert(::clock_gettime(CLOCK_REALTIME, &ts) == 0);
        return static_cast<std::uint64_t>(ts.tv_sec) * 1'000'000'000ULL +
               static_cast<std::uint64_t>(ts.tv_nsec);
    };

    const std::uint64_t before_ns = realtime_ns();
    auto msg = encode_itch_add(42, 1'000'000, 1, 'B', 100, 1'500'000);
    auto pkt = wrap_moldudp64(1, 1, msg);
    const ssize_t sent = ::sendto(
        tx_fd, pkt.data(), pkt.size(), 0, reinterpret_cast<const sockaddr*>(&dst), sizeof(dst));
    assert(sent == static_cast<ssize_t>(pkt.size()));

    assert(udp_rx.wait_readable(500));
    std::array<std::byte, 256> rx_buf{};
    DatagramPacket dp{};
    assert(udp_rx.poll_datagram(rx_buf.data(), rx_buf.size(), dp));
    const std::uint64_t after_ns = realtime_ns();

    // nic_ingest_ts_ns must be within 50ms of real CLOCK_REALTIME receipt time (not a 1e9 counter).
    constexpr std::uint64_t kTolNs = 50'000'000ULL;
    assert(dp.nic_ingest_ts_ns + kTolNs >= before_ns);
    assert(dp.nic_ingest_ts_ns <= after_ns + kTolNs);

    ::close(tx_fd);
    udp_rx.close_socket();

    // Also verify end_to_end latency histogram records plausible (< 50ms) non-negative values.
    NullSink sink;
    RecordingReplay replay;
    MarketDataPlatform<2, 64, 64, 4, 1> platform(sink, replay, /*venue_id=*/1, /*hot_threshold=*/10000);
    CanonicalEnvelope env{};
    env.header.msg_type = MsgType::EquityL3;
    env.header.instrument_id = 42;
    env.header.venue_seq = 1;
    env.header.exchange_ts_ns = 1'000'000;  // ITCH ns since midnight (different clock domain)
    env.header.ingest_ts_ns = dp.nic_ingest_ts_ns;
    env.set_payload(EquityL3Payload{.order_id = 1, .price_ns = 150'000'000'000LL, .size = 100});

    const std::uint64_t proc_ns = realtime_ns();
    platform.on_feed_packet(env, kFlagLineA, proc_ns);
    const std::uint64_t dist_ns = realtime_ns();
    platform.poll_distribution(0, dist_ns, [](const CanonicalEnvelope&) noexcept {});
    platform.poll_distribution(1, dist_ns, [](const CanonicalEnvelope&) noexcept {});

    const auto& e2e = platform.latency_tracker().end_to_end();
    assert(e2e.count() == 1);
    assert(e2e.bucket(6) == 0);  // Must NOT be > 500us (+Inf) on localhost!
}

}  // namespace

int main() {
    test_session_rollover_resets_arbitration();
    test_real_udp_loopback_ingest();
    test_recorded_feed_packet_loss_and_recovery();
    test_socket_error_handling_and_rcvbuf();
    test_moldudp64_framing_robustness();
    test_clean_shutdown_wakeup();
    test_deterministic_loss_patterns();
    test_sustained_udp_loopback_with_replay_recovery();
    test_udp_real_ingest_timestamps_and_plausible_latency();
    std::cout << "All C++20 live feed integration checks passed!\n";
    return 0;
}
