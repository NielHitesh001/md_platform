#include "distribution_transport.hpp"
#include "marketdata_pipeline.hpp"

#include <cassert>
#include <iostream>
#include <vector>

using namespace md::hotpath;
using namespace md::dist;
using namespace md::archive;
using namespace md::recovery;
using namespace md::platform;

namespace {

class MockWireSender final : public IWireSender {
public:
    bool connected{true};
    bool backpressured{false};
    std::uint64_t frames_sent{0};
    std::size_t bytes_sent{0};

    bool is_connected() const noexcept override { return connected; }
    PublishStatus send_frame(const std::byte*, std::size_t size_bytes) noexcept override {
        if (!connected) return PublishStatus::Disconnected;
        if (backpressured) return PublishStatus::Backpressure;
        ++frames_sent;
        bytes_sent += size_bytes;
        return PublishStatus::Ok;
    }
};

class MockSink final : public IObjectSink {
public:
    bool put_segment(std::uint64_t, const std::byte*, std::size_t) noexcept override { return true; }
};

class MockReplay final : public IReplayClient {
public:
    bool request_replay(const ReplayRequest&) noexcept override { return true; }
};

CanonicalEnvelope make_tick(std::uint64_t inst, std::uint64_t seq, std::int64_t px, std::uint64_t ts) {
    CanonicalEnvelope env{};
    env.header.msg_type = MsgType::EquityL3;
    env.header.asset_class = AssetClass::Equity;
    env.header.instrument_id = inst;
    env.header.venue_seq = seq;
    env.header.exchange_ts_ns = ts - 100;
    env.header.ingest_ts_ns = ts;
    env.set_payload(EquityL3Payload{.order_id = seq, .price_ns = px, .size = 100});
    return env;
}

void test_multi_process_and_multi_host_fanout() {
    MockSink sink;
    MockReplay replay;
    MarketDataPlatform<2, 64, 64, 4, 1> platform(sink, replay, /*venue_id=*/1, /*hot_threshold=*/100);

    const EntitlementKey m2m_key{100, 1, 1, AssetClass::Equity};
    const EntitlementKey ui_key{200, 2, 1, AssetClass::Equity};
    const EntitlementKey denied_key{300, 3, 1, AssetClass::Equity};

    assert(platform.control().update_entitlement(
        platform.entitlements(),
        EntitlementRule{m2m_key, DeliveryMode::UnconflatedRealTime, DepthLevel::L3}));
    assert(platform.control().update_entitlement(
        platform.entitlements(),
        EntitlementRule{ui_key, DeliveryMode::ConflatedRealTime, DepthLevel::L1}));

    // Co-located SHM IPC ring for M2M consumer, RDMA batch transport for remote M2M, TCP/gRPC for UI
    SpscRingBuffer<CanonicalEnvelope, 4> shm_ring;  // usable cap 3
    ShmRingTransport<4> shm_m2m(shm_ring);

    MockWireSender rdma_sender;
    RemoteFrameTransport<2> rdma_m2m(TransportKind::RdmaRoCE, rdma_sender);

    MockWireSender grpc_sender;
    RemoteFrameTransport<1> grpc_ui(TransportKind::TcpGrpc, grpc_sender);

    DistributionFanoutBus<16> bus;
    assert(bus.register_subscriber(
        1, platform.gateway(), m2m_key, DeliveryMode::UnconflatedRealTime, DepthLevel::L3, shm_m2m));
    assert(bus.register_subscriber(
        2, platform.gateway(), m2m_key, DeliveryMode::UnconflatedRealTime, DepthLevel::L3, rdma_m2m));
    assert(bus.register_subscriber(
        3, platform.gateway(), ui_key, DeliveryMode::ConflatedRealTime, DepthLevel::L1, grpc_ui));
    assert(!bus.register_subscriber(
        4, platform.gateway(), denied_key, DeliveryMode::UnconflatedRealTime, DepthLevel::L3, shm_m2m));

    // Ingest 4 ticks for instrument 42
    for (std::uint64_t seq = 1; seq <= 4; ++seq) {
        platform.on_feed_packet(
            make_tick(42, seq, static_cast<std::int64_t>(100'000 + seq), 1'000'000 + seq),
            kFlagLineA,
            1'000'100 + seq);
    }

    for (std::size_t p = 0; p < platform.kTotalPartitions; ++p) {
        platform.poll_distribution(p, 1'001'000, [&](const CanonicalEnvelope& e) {
            bus.publish_unconflated(e, 1);
        });
    }
    platform.conflator().flush_due(1'001'000, [&](const CanonicalEnvelope& e) {
        bus.publish_conflated(e, 1);
    });

    // SHM ring (usable cap 3) accepted 3 and signaled 1 backpressure; RDMA batched 4 ticks into 2 frames.
    assert(shm_ring.size_approx() == 3);
    assert(bus.metrics().backpressure_events == 1);
    assert(rdma_sender.frames_sent == 2);
    assert(rdma_m2m.buffered() == 0);

    // L1 authorization does not cause L3-to-L1 projection. Until a view builder
    // exists, the subscriber receives no L3 equity order event.
    assert(grpc_sender.frames_sent == 0);
    assert(bus.metrics().conflated_published == 0);

    // Disconnected transport is cleanly skipped without crashing.
    grpc_sender.connected = false;
    auto option_quote = make_tick(42, 5, 100'005, 2'000'000);
    option_quote.header.msg_type = MsgType::OptionQuote;
    bus.publish_conflated(option_quote, 1);
    assert(bus.metrics().disconnected_skips == 1);

    grpc_sender.connected = true;
    const auto conflated_before_revoke = bus.metrics().conflated_published;
    assert(platform.control().update_entitlement(
        platform.entitlements(),
        EntitlementRule{ui_key, DeliveryMode::Denied, DepthLevel::None}));
    option_quote.header.venue_seq = 6;
    bus.publish_conflated(option_quote, 1);
    assert(bus.metrics().conflated_published == conflated_before_revoke);
    // Invalid enum values are rejected at rule publication.
    assert(!platform.control().update_entitlement(
        platform.entitlements(),
        EntitlementRule{m2m_key, static_cast<DeliveryMode>(200), DepthLevel::L3}));
}

void test_remote_batch_stays_bounded_after_backpressure() {
    MockWireSender sender;
    RemoteFrameTransport<2> transport(TransportKind::RdmaRoCE, sender);
    assert(transport.publish(make_tick(1, 1, 100, 1'000)) == PublishStatus::Ok);
    sender.backpressured = true;
    assert(transport.publish(make_tick(1, 2, 101, 2'000)) == PublishStatus::Backpressure);
    assert(transport.buffered() == 2);
    assert(transport.publish(make_tick(1, 3, 102, 3'000)) == PublishStatus::Backpressure);
    assert(transport.buffered() == 2);
    sender.backpressured = false;
    assert(transport.flush() == PublishStatus::Ok);
    assert(transport.buffered() == 0);
    assert(sender.bytes_sent == 2 * sizeof(CanonicalEnvelope));
}

void test_l1_subscriber_does_not_receive_l3_equity_events() {
    MockSink sink;
    MockReplay replay;
    MarketDataPlatform<2, 64, 64, 4, 1> platform(sink, replay, 1);
    const EntitlementKey l1_key{400, 4, 1, AssetClass::Equity};
    assert(platform.control().update_entitlement(
        platform.entitlements(),
        EntitlementRule{l1_key, DeliveryMode::ConflatedRealTime, DepthLevel::L1}));
    MockWireSender sender;
    RemoteFrameTransport<1> transport(TransportKind::TcpGrpc, sender);
    DistributionFanoutBus<2> bus;
    assert(bus.register_subscriber(
        4, platform.gateway(), l1_key, DeliveryMode::ConflatedRealTime, DepthLevel::L1, transport));

    bus.publish_conflated(make_tick(42, 10, 101'000, 2'000'000), 1);
    assert(sender.frames_sent == 0);
    assert(bus.metrics().conflated_published == 0);
}

}  // namespace

int main() {
    test_multi_process_and_multi_host_fanout();
    test_remote_batch_stays_bounded_after_backpressure();
    test_l1_subscriber_does_not_receive_l3_equity_events();
    std::cout << "All C++20 distribution transport checks passed!\n";
    return 0;
}
