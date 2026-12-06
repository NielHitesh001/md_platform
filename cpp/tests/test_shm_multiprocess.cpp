#include "marketdata_pipeline.hpp"
#include "shm_ipc_transport.hpp"

#include <cassert>
#include <cstddef>
#include <cstdint>
#include <iostream>
#include <memory>
#include <sys/socket.h>
#include <sys/wait.h>
#include <unistd.h>

using namespace md::hotpath;
using namespace md::dist;
using namespace md::archive;
using namespace md::recovery;
using namespace md::platform;

namespace {

class NullSink final : public IObjectSink {
public:
    bool put_segment(std::uint64_t, const std::byte*, std::size_t) noexcept override {
        return true;
    }
};

class NullReplay final : public IReplayClient {
public:
    bool request_replay(const ReplayRequest&) noexcept override { return true; }
};

CanonicalEnvelope make_msg(std::uint64_t inst, std::uint64_t seq) noexcept {
    CanonicalEnvelope env{};
    env.header.msg_type = MsgType::EquityL3;
    env.header.asset_class = AssetClass::Equity;
    env.header.instrument_id = inst;
    env.header.venue_seq = seq;
    env.header.ingest_ts_ns = 1'000'000 + seq * 100;
    env.set_payload(EquityL3Payload{
        .order_id = seq,
        .price_ns = 100'000'000'000LL,
        .size = 50,
        .side = 0,
        .action = 0,
        .reserved = 0,
    });
    return env;
}

// 1. Multi-process shared-memory IPC via frozen ShmRingTransport + DistributionFanoutBus.
void test_multiprocess_shm_ipc() {
    PosixShmRing<128> shm;
    assert(shm.create_anonymous_shared());

    constexpr std::uint64_t kCount = 100;
    const pid_t pid = ::fork();
    assert(pid >= 0);

    if (pid == 0) {
        // Child process: M2M consumer reading unconflated envelopes from shared memory.
        std::uint64_t received = 0;
        std::uint64_t last_seq = 0;
        CanonicalEnvelope env{};
        while (received < kCount) {
            if (shm.ring().try_pop(env)) {
                if (env.header.venue_seq != last_seq + 1) _exit(2);
                last_seq = env.header.venue_seq;
                ++received;
            } else {
                ::usleep(50);
            }
        }
        _exit(received == kCount ? 0 : 3);
    }

    // Parent process: MarketDataPlatform -> poll_distribution -> DistributionFanoutBus -> ShmRingTransport.
    NullSink sink;
    NullReplay replay;
    using PlatformT = MarketDataPlatform<1, 256, 64, 16, 1>;
    auto platform = std::make_unique<PlatformT>(sink, replay, /*venue_id=*/1, /*hot_threshold=*/10'000);

    const EntitlementKey m2m_key{100, 1, 1, AssetClass::Equity};
    assert(platform->control().update_entitlement(
        platform->entitlements(),
        EntitlementRule{m2m_key, DeliveryMode::UnconflatedRealTime, DepthLevel::L3, true}));

    ShmRingTransport<128> shm_transport(shm.ring());
    DistributionFanoutBus<8> bus;
    assert(bus.register_subscriber(
        1, platform->gateway(), m2m_key, DeliveryMode::UnconflatedRealTime, DepthLevel::L3, shm_transport));

    for (std::uint64_t s = 1; s <= kCount; ++s) {
        platform->on_feed_packet(make_msg(55, s), kFlagLineA, 1'000'000 + s * 100);
    }

    for (std::size_t p = 0; p < PlatformT::kTotalPartitions; ++p) {
        platform->poll_distribution(p, 2'000'000, [&](const CanonicalEnvelope& env) {
            bus.publish_unconflated(env);
        });
    }
    assert(bus.metrics().unconflated_published == kCount);
    assert(bus.metrics().backpressure_events == 0);

    int status = 0;
    assert(::waitpid(pid, &status, 0) == pid);
    assert(WIFEXITED(status) && WEXITSTATUS(status) == 0);
}

// 2. Multi-process socket IPC via frozen RemoteFrameTransport + PosixSocketWireSender.
void test_multiprocess_socket_wire_sender() {
    int sv[2]{-1, -1};
    assert(::socketpair(AF_UNIX, SOCK_STREAM, 0, sv) == 0);

    constexpr std::uint64_t kCount = 32;
    const pid_t pid = ::fork();
    assert(pid >= 0);

    if (pid == 0) {
        ::close(sv[0]);
        std::uint64_t received = 0;
        CanonicalEnvelope env{};
        while (received < kCount) {
            std::byte* dst = reinterpret_cast<std::byte*>(&env);
            std::size_t got = 0;
            while (got < sizeof(env)) {
                const ssize_t n = ::recv(sv[1], dst + got, sizeof(env) - got, 0);
                if (n <= 0) _exit(4);
                got += static_cast<std::size_t>(n);
            }
            if (env.header.venue_seq != received + 1) _exit(5);
            ++received;
        }
        ::close(sv[1]);
        _exit(0);
    }

    ::close(sv[1]);
    PosixSocketWireSender sender(sv[0]);
    RemoteFrameTransport<8> remote(TransportKind::TcpGrpc, sender);
    for (std::uint64_t s = 1; s <= kCount; ++s) {
        assert(remote.publish(make_msg(66, s)) == PublishStatus::Ok);
    }
    assert(remote.flush() == PublishStatus::Ok);
    ::close(sv[0]);

    int status = 0;
    assert(::waitpid(pid, &status, 0) == pid);
    assert(WIFEXITED(status) && WEXITSTATUS(status) == 0);

    // Disconnected check
    sender.set_disconnected();
    assert(remote.publish(make_msg(66, 99)) == PublishStatus::Disconnected);
}

}  // namespace

int main() {
    test_multiprocess_shm_ipc();
    test_multiprocess_socket_wire_sender();
    std::cout << "All C++20 multi-process SHM & socket IPC checks passed!\n";
    return 0;
}
