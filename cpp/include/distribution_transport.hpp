#pragma once

#include "entitlements_gateway.hpp"
#include "marketdata_hotpath.hpp"

#include <array>
#include <cstddef>
#include <cstdint>

namespace md::dist {

enum class TransportKind : std::uint8_t {
    InProcess = 0,
    SharedMemoryIPC = 1,
    RdmaRoCE = 2,
    TcpGrpc = 3,
};

enum class PublishStatus : std::uint8_t {
    Ok = 0,
    Backpressure = 1,
    Disconnected = 2,
};

// Abstract zero-allocation transport for fanning out CanonicalEnvelopes across
// co-located processes (SHM) or remote hosts (RDMA / TCP / gRPC).
class IDistributionTransport {
public:
    virtual ~IDistributionTransport() = default;

    [[nodiscard]] virtual TransportKind kind() const noexcept = 0;
    [[nodiscard]] virtual bool is_connected() const noexcept = 0;
    [[nodiscard]] virtual PublishStatus publish(
        const md::hotpath::CanonicalEnvelope& env) noexcept = 0;
};

// Co-located IPC transport backed by a lock-free SPSC ring (e.g. mmap / POSIX shm_open).
// Preserves single-writer -> single-reader zero-copy semantics for M2M consumers.
template <std::size_t RingCap>
class ShmRingTransport final : public IDistributionTransport {
public:
    explicit ShmRingTransport(
        md::hotpath::SpscRingBuffer<md::hotpath::CanonicalEnvelope, RingCap>& shm_ring,
        bool connected = true) noexcept
        : shm_ring_(shm_ring), connected_(connected) {}

    [[nodiscard]] TransportKind kind() const noexcept override {
        return TransportKind::SharedMemoryIPC;
    }

    [[nodiscard]] bool is_connected() const noexcept override { return connected_; }
    void set_connected(bool c) noexcept { connected_ = c; }

    [[nodiscard]] PublishStatus publish(
        const md::hotpath::CanonicalEnvelope& env) noexcept override {
        if (!connected_) return PublishStatus::Disconnected;
        return shm_ring_.try_push(env) ? PublishStatus::Ok : PublishStatus::Backpressure;
    }

private:
    md::hotpath::SpscRingBuffer<md::hotpath::CanonicalEnvelope, RingCap>& shm_ring_;
    bool connected_;
};

// Pluggable wire sender for cross-host transports (RDMA Verbs, TCP socket, or gRPC stream).
class IWireSender {
public:
    virtual ~IWireSender() = default;
    [[nodiscard]] virtual bool is_connected() const noexcept = 0;
    [[nodiscard]] virtual PublishStatus send_frame(
        const std::byte* data,
        std::size_t size_bytes) noexcept = 0;
};

// Cross-host transport skeleton (RDMA / TCP / gRPC) with fixed-size staging buffer.
template <std::size_t BatchCap = 16>
class RemoteFrameTransport final : public IDistributionTransport {
public:
    RemoteFrameTransport(TransportKind kind, IWireSender& sender) noexcept
        : kind_(kind), sender_(sender) {}

    [[nodiscard]] TransportKind kind() const noexcept override { return kind_; }
    [[nodiscard]] bool is_connected() const noexcept override { return sender_.is_connected(); }

    [[nodiscard]] PublishStatus publish(
        const md::hotpath::CanonicalEnvelope& env) noexcept override {
        if (!sender_.is_connected()) return PublishStatus::Disconnected;
        if (count_ == BatchCap) {
            const auto flush_status = flush();
            if (flush_status != PublishStatus::Ok) return flush_status;
        }
        batch_[count_++] = env;
        if (count_ == BatchCap) {
            return flush();
        }
        return PublishStatus::Ok;
    }

    [[nodiscard]] PublishStatus flush() noexcept {
        if (count_ == 0) return PublishStatus::Ok;
        const auto st = sender_.send_frame(
            reinterpret_cast<const std::byte*>(batch_.data()),
            count_ * sizeof(md::hotpath::CanonicalEnvelope));
        if (st == PublishStatus::Ok) {
            count_ = 0;
        }
        return st;
    }

    [[nodiscard]] std::size_t buffered() const noexcept { return count_; }

private:
    TransportKind kind_;
    IWireSender& sender_;
    std::array<md::hotpath::CanonicalEnvelope, BatchCap> batch_{};
    std::size_t count_{0};
};

struct FanoutMetrics {
    std::uint64_t unconflated_published{0};
    std::uint64_t conflated_published{0};
    std::uint64_t backpressure_events{0};
    std::uint64_t disconnected_skips{0};
};

// Fixed-capacity multi-process / multi-host Distribution Fan-Out Bus.
// Enforces entitlement authorization at registration and keeps M2M unconflated
// fan-out strictly separated from edge-conflated human/terminal fan-out.
template <std::size_t MaxSubscribers = 32>
class DistributionFanoutBus {
public:
    struct SubscriberSlot {
        std::uint32_t subscriber_id{0};
        DeliveryMode mode{DeliveryMode::Denied};
        DepthLevel max_depth{DepthLevel::None};
        EntitlementKey key{};
        DeliveryMode requested_mode{DeliveryMode::Denied};
        DepthLevel requested_depth{DepthLevel::None};
        const void* cache{nullptr};
        EntitlementRule (*lookup_rule)(const void*, const EntitlementKey&) noexcept{nullptr};
        IDistributionTransport* transport{nullptr};
        bool occupied{false};
    };

    template <std::size_t TableSize>
    bool register_subscriber(std::uint32_t subscriber_id,
                             DistributionGateway<TableSize>& gateway,
                             const EntitlementKey& key,
                             DeliveryMode requested_mode,
                             DepthLevel requested_depth,
                             IDistributionTransport& transport) noexcept {
        const auto decision =
            gateway.authorize_subscription(key, requested_mode, requested_depth);
        if (!decision.allowed) {
            return false;
        }
        for (auto& s : subscribers_) {
            if (!s.occupied || s.subscriber_id == subscriber_id) {
                s = SubscriberSlot{
                    .subscriber_id = subscriber_id,
                    .mode = decision.mode,
                    .max_depth = decision.max_depth,
                    .key = key,
                    .requested_mode = requested_mode,
                    .requested_depth = requested_depth,
                    .cache = &gateway.cache(),
                    .lookup_rule = [](const void* cache, const EntitlementKey& lookup_key) noexcept {
                        return static_cast<const EntitlementsCache<TableSize>*>(cache)->lookup(
                            lookup_key);
                    },
                    .transport = &transport,
                    .occupied = true,
                };
                return true;
            }
        }
        return false;
    }

    // M2M unconflated fan-out (SHM IPC / RDMA): never touches conflated subscribers.
    void publish_unconflated(const md::hotpath::CanonicalEnvelope& env,
                             std::uint16_t venue_id) noexcept {
        for (auto& s : subscribers_) {
            if (!s.occupied || s.mode != DeliveryMode::UnconflatedRealTime || s.transport == nullptr) {
                continue;
            }
            if (!still_authorized(s, env, venue_id)) {
                s.occupied = false;
                continue;
            }
            if (!within_requested_depth(s, env)) continue;
            const auto st = s.transport->publish(env);
            if (st == PublishStatus::Ok) {
                ++metrics_.unconflated_published;
            } else if (st == PublishStatus::Backpressure) {
                ++metrics_.backpressure_events;
            } else {
                ++metrics_.disconnected_skips;
            }
        }
    }

    // Edge-conflated fan-out (Human UI / TCP-gRPC): isolated from M2M unconflated subscribers.
    void publish_conflated(const md::hotpath::CanonicalEnvelope& env,
                           std::uint16_t venue_id) noexcept {
        for (auto& s : subscribers_) {
            if (!s.occupied || s.mode != DeliveryMode::ConflatedRealTime || s.transport == nullptr) {
                continue;
            }
            if (!still_authorized(s, env, venue_id)) {
                s.occupied = false;
                continue;
            }
            if (!within_requested_depth(s, env)) continue;
            const auto st = s.transport->publish(env);
            if (st == PublishStatus::Ok) {
                ++metrics_.conflated_published;
            } else if (st == PublishStatus::Backpressure) {
                ++metrics_.backpressure_events;
            } else {
                ++metrics_.disconnected_skips;
            }
        }
    }

    [[nodiscard]] const FanoutMetrics& metrics() const noexcept { return metrics_; }

private:
    [[nodiscard]] static bool within_requested_depth(
        const SubscriberSlot& subscriber,
        const md::hotpath::CanonicalEnvelope& env) noexcept {
        if (env.header.msg_type == md::hotpath::MsgType::EquityL3 ||
            env.header.msg_type == md::hotpath::MsgType::EquityL3Replace) {
            return static_cast<std::uint8_t>(subscriber.requested_depth) >=
                   static_cast<std::uint8_t>(DepthLevel::L3);
        }
        return true;
    }

    [[nodiscard]] static bool still_authorized(
        const SubscriberSlot& subscriber,
        const md::hotpath::CanonicalEnvelope& env,
        std::uint16_t venue_id) noexcept {
        if (subscriber.lookup_rule == nullptr || subscriber.cache == nullptr ||
            subscriber.key.venue_id != venue_id ||
            subscriber.key.asset_class != env.header.asset_class) {
            return false;
        }
        const auto rule = subscriber.lookup_rule(subscriber.cache, subscriber.key);
        return EntitlementsCache<1>::valid_rule(rule) && rule.mode != DeliveryMode::Denied &&
               static_cast<std::uint8_t>(subscriber.requested_mode) <=
                   static_cast<std::uint8_t>(rule.mode) &&
               static_cast<std::uint8_t>(subscriber.requested_depth) <=
                   static_cast<std::uint8_t>(rule.max_depth);
    }

    std::array<SubscriberSlot, MaxSubscribers> subscribers_{};
    FanoutMetrics metrics_{};
};

}  // namespace md::dist
