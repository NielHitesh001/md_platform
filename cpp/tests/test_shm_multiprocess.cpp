#include "marketdata_pipeline.hpp"
#include "shm_ipc_transport.hpp"

#include <cassert>
#include <array>
#include <cerrno>
#include <cstddef>
#include <cstdint>
#include <iostream>
#include <memory>
#include <fcntl.h>
#include <string>
#include <vector>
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
            bus.publish_unconflated(env, 1);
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

void test_socket_sender_resumes_partial_frames_and_suppresses_sigpipe() {
    int sv[2]{-1, -1};
    assert(::socketpair(AF_UNIX, SOCK_STREAM, 0, sv) == 0);
    int sndbuf = 4096;
    assert(::setsockopt(sv[0], SOL_SOCKET, SO_SNDBUF, &sndbuf, sizeof(sndbuf)) == 0);
    for (int fd : sv) {
        const int flags = ::fcntl(fd, F_GETFL, 0);
        assert(flags >= 0 && ::fcntl(fd, F_SETFL, flags | O_NONBLOCK) == 0);
    }

    std::vector<std::byte> expected(1U << 20);
    for (std::size_t i = 0; i < expected.size(); ++i) {
        expected[i] = static_cast<std::byte>((i * 37U) & 0xFFU);
    }
    PosixSocketWireSender sender(sv[0]);
    std::vector<std::byte> received;
    received.reserve(expected.size());
    std::array<std::byte, 8192> buffer{};
    bool completed = false;
    while (!completed) {
        const auto status = sender.send_frame(expected.data(), expected.size());
        assert(status == PublishStatus::Backpressure || status == PublishStatus::Ok);
        completed = status == PublishStatus::Ok;
        for (;;) {
            const ssize_t n = ::recv(sv[1], buffer.data(), buffer.size(), 0);
            if (n > 0) {
                received.insert(received.end(), buffer.begin(), buffer.begin() + n);
                continue;
            }
            assert(n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK));
            break;
        }
    }
    while (received.size() < expected.size()) {
        const ssize_t n = ::recv(sv[1], buffer.data(), buffer.size(), 0);
        if (n > 0) received.insert(received.end(), buffer.begin(), buffer.begin() + n);
        else assert(n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK));
    }
    assert(received == expected);
    ::close(sv[0]);
    ::close(sv[1]);

    int broken[2]{-1, -1};
    assert(::socketpair(AF_UNIX, SOCK_STREAM, 0, broken) == 0);
    ::close(broken[1]);
    PosixSocketWireSender no_sigpipe(broken[0]);
    const std::byte one{1};
    assert(no_sigpipe.send_frame(&one, 1) == PublishStatus::Disconnected);
}

void test_named_shm_exclusive_create_and_short_attach() {
    assert(!md::dist::detail::shared_region_size_is_valid(16, 1024));
    assert(md::dist::detail::shared_region_size_is_valid(1024, 1024));
    const std::string name = "/mds_" + std::to_string(::getpid());
    (void)::shm_unlink(name.c_str());
    PosixShmRing<8> creator;
    assert(creator.open_named(name.c_str(), true));
    PosixShmRing<8> duplicate;
    assert(!duplicate.open_named(name.c_str(), true));
    PosixShmRing<8> attached;
    assert(attached.open_named(name.c_str(), false));
    attached.close_mapping();
    creator.close_mapping();
    assert(::shm_unlink(name.c_str()) == 0);

    const std::string short_name = name + "_s";
    (void)::shm_unlink(short_name.c_str());
    const int fd = ::shm_open(short_name.c_str(), O_CREAT | O_EXCL | O_RDWR, 0600);
    assert(fd >= 0);
    struct RegionHeader {
        std::uint64_t magic;
        std::uint32_t wire_version;
        std::uint32_t ring_capacity;
    } header{PosixShmRing<1024>::kMagic, md::version::kCanonicalWireVersion, 1024};
    assert(::ftruncate(fd, static_cast<off_t>(sizeof(RegionHeader))) == 0);
    void* header_mapping = ::mmap(
        nullptr, sizeof(header), PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
    assert(header_mapping != MAP_FAILED);
    std::memcpy(header_mapping, &header, sizeof(header));
    assert(::msync(header_mapping, sizeof(header), MS_SYNC) == 0);
    assert(::munmap(header_mapping, sizeof(header)) == 0);
    ::close(fd);
    PosixShmRing<1024> short_attach;
    assert(!short_attach.open_named(short_name.c_str(), false));
    assert(::shm_unlink(short_name.c_str()) == 0);
}

}  // namespace

int main() {
    test_multiprocess_shm_ipc();
    test_multiprocess_socket_wire_sender();
    test_socket_sender_resumes_partial_frames_and_suppresses_sigpipe();
    test_named_shm_exclusive_create_and_short_attach();
    std::cout << "All C++20 multi-process SHM & socket IPC checks passed!\n";
    return 0;
}
