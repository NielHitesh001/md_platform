#pragma once

#include "archive_agent.hpp"
#include "conflation_engine.hpp"
#include "control_plane.hpp"
#include "entitlements_gateway.hpp"
#include "hot_symbol_isolation.hpp"
#include "marketdata_hotpath.hpp"
#include "numa_topology.hpp"
#include "os_affinity.hpp"
#include "recovery_engine.hpp"

#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <semaphore>
#include <thread>
#include <type_traits>

namespace md::platform {

struct DrainReport {
    std::size_t dist_events_drained{0};
    std::size_t conflated_flushed{0};
    std::uint64_t archive_events_drained{0};
    bool all_rings_empty{false};
    bool all_archival_flushed{false};
};

struct RecoveryUpdate {
    md::hotpath::CanonicalEnvelope snapshot{};
    std::uint64_t now_ns{0};
};

// Bounded MPSC mailbox: replay workers publish updates, the feed owner applies them.
template <std::size_t Capacity>
class RecoveryUpdateQueue {
    static_assert(Capacity >= 2 && (Capacity & (Capacity - 1)) == 0);
    static_assert(std::is_trivially_copyable_v<RecoveryUpdate>);

    struct Cell {
        std::atomic<std::size_t> sequence{0};
        RecoveryUpdate update{};
    };

public:
    RecoveryUpdateQueue() noexcept {
        for (std::size_t i = 0; i < Capacity; ++i) {
            cells_[i].sequence.store(i, std::memory_order_relaxed);
        }
    }

    RecoveryUpdateQueue(const RecoveryUpdateQueue&) = delete;
    RecoveryUpdateQueue& operator=(const RecoveryUpdateQueue&) = delete;

    [[nodiscard]] bool try_push(const RecoveryUpdate& update) noexcept {
        std::size_t pos = enqueue_pos_.load(std::memory_order_relaxed);
        Cell* cell = nullptr;
        for (;;) {
            cell = &cells_[pos & kMask];
            const std::size_t seq = cell->sequence.load(std::memory_order_acquire);
            const auto diff = static_cast<std::intptr_t>(seq) - static_cast<std::intptr_t>(pos);
            if (diff == 0) {
                if (enqueue_pos_.compare_exchange_weak(
                        pos, pos + 1, std::memory_order_relaxed, std::memory_order_relaxed)) {
                    break;
                }
            } else if (diff < 0) {
                return false;
            } else {
                pos = enqueue_pos_.load(std::memory_order_relaxed);
            }
        }
        cell->update = update;
        cell->sequence.store(pos + 1, std::memory_order_release);
        return true;
    }

    [[nodiscard]] bool try_pop(RecoveryUpdate& update) noexcept {
        Cell& cell = cells_[dequeue_pos_ & kMask];
        const std::size_t seq = cell.sequence.load(std::memory_order_acquire);
        const auto diff = static_cast<std::intptr_t>(seq) -
                          static_cast<std::intptr_t>(dequeue_pos_ + 1);
        if (diff != 0) return false;
        update = cell.update;
        cell.sequence.store(dequeue_pos_ + Capacity, std::memory_order_release);
        ++dequeue_pos_;
        return true;
    }

private:
    static constexpr std::size_t kMask = Capacity - 1;
    std::array<Cell, Capacity> cells_{};
    std::atomic<std::size_t> enqueue_pos_{0};
    std::size_t dequeue_pos_{0};
};

// End-to-End Orchestration Layer wiring:
//   ABArbitrator + Recovery -> HotSymbolRouter -> TickerPlantPartition(s) ->
//   Dual Rings (Distribution + Archive) -> BackgroundUploadAgent & DistributionGateway/Conflation.
template <std::size_t NumSharedPartitions,
          std::size_t RingCap,
          std::size_t MaxInstruments,
          std::size_t MaxSegmentEvents,
          std::size_t NumFastLanePartitions = 1>
class MarketDataPlatform {
public:
    static_assert(NumSharedPartitions >= 1, "At least one shared partition is required");
    static_assert(NumFastLanePartitions >= 1, "At least one fast-lane partition is required");

    static constexpr std::size_t kFirstFastLaneIdx = NumSharedPartitions;
    static constexpr std::size_t kFastLaneIdx = NumSharedPartitions;
    static constexpr std::size_t kTotalPartitions = NumSharedPartitions + NumFastLanePartitions;
    static constexpr std::size_t kWorkerQueueCapacity = 4096;

private:
    struct PartitionWorkItem {
        md::hotpath::CanonicalEnvelope envelope{};
        std::uint64_t now_ns{0};
    };

    struct PartitionWorkerState {
        md::hotpath::SpscRingBuffer<PartitionWorkItem, kWorkerQueueCapacity> queue{};
        std::counting_semaphore<static_cast<std::ptrdiff_t>(kWorkerQueueCapacity)> wake{0};
        std::atomic<std::size_t> outstanding{0};
        std::atomic<bool> ready{false};
        std::atomic<int> startup_error{0};
        std::thread thread{};
    };

public:

    MarketDataPlatform(md::archive::IObjectSink& object_sink,
                       md::recovery::IReplayClient& replay_client,
                       std::uint32_t venue_id = 1,
                       std::uint64_t hot_threshold = 1000,
                       std::uint64_t max_arch_bps = 10'000'000,
                       std::uint64_t max_arch_iops = 1000,
                       std::uint64_t conflation_interval_ns = 100'000'000ULL) noexcept
        : venue_id_(venue_id),
          replay_client_(replay_client),
          router_(NumSharedPartitions),
          control_(hot_threshold),
          gateway_(entitlements_),
          conflator_(conflation_interval_ns),
          archive_agents_(make_archive_agents(
              archive_rings_,
              object_sink,
              max_arch_bps,
              max_arch_iops,
              std::make_index_sequence<kTotalPartitions>{})) {}

    ~MarketDataPlatform() { stop_partition_workers(); }

    MarketDataPlatform(const MarketDataPlatform&) = delete;
    MarketDataPlatform& operator=(const MarketDataPlatform&) = delete;

    [[nodiscard]] bool start_partition_workers(
        const std::array<std::int32_t, kTotalPartitions>& cpu_cores) noexcept {
        if (worker_start_attempted_) return workers_enabled_;
        worker_start_attempted_ = true;
        for (std::size_t pid = 0; pid < kTotalPartitions; ++pid) {
            try {
                worker_states_[pid].thread = std::thread([this, pid, cpu = cpu_cores[pid]] {
                    int affinity_error = 0;
#if defined(__linux__)
                    if (cpu >= 0) {
                        affinity_error = apply_current_thread_cpu_affinity(cpu);
                    }
#else
                    (void)cpu;
#endif
                    auto& state = worker_states_[pid];
                    state.startup_error.store(affinity_error, std::memory_order_relaxed);
                    state.ready.store(true, std::memory_order_release);
                    if (affinity_error != 0) return;

                    for (;;) {
                        state.wake.acquire();
                        if (worker_stop_requested_.load(std::memory_order_acquire) &&
                            state.outstanding.load(std::memory_order_acquire) == 0) {
                            break;
                        }
                        PartitionWorkItem item{};
                        if (!state.queue.try_pop(item)) continue;
                        if (!partitions_[pid].process(item.envelope, item.now_ns)) {
                            alerts_.on_edge_backpressure();
                        }
                        state.outstanding.fetch_sub(1, std::memory_order_release);
                    }
                });
            } catch (...) {
                stop_partition_workers();
                return false;
            }
        }

        for (std::size_t pid = 0; pid < kTotalPartitions; ++pid) {
            while (!worker_states_[pid].ready.load(std::memory_order_acquire)) {
                std::this_thread::yield();
            }
            if (worker_states_[pid].startup_error.load(std::memory_order_relaxed) != 0) {
                stop_partition_workers();
                return false;
            }
        }
        workers_enabled_ = true;
        return true;
    }

    void wait_for_partition_workers_idle() noexcept {
        if (!workers_enabled_) return;
        for (auto& state : worker_states_) {
            while (state.outstanding.load(std::memory_order_acquire) != 0) {
                std::this_thread::yield();
            }
        }
    }

    void stop_partition_workers() noexcept {
        worker_stop_requested_.store(true, std::memory_order_release);
        for (auto& state : worker_states_) {
            if (state.thread.joinable()) state.wake.release();
        }
        for (auto& state : worker_states_) {
            if (state.thread.joinable()) state.thread.join();
        }
        workers_enabled_ = false;
    }

    [[nodiscard]] bool partition_workers_enabled() const noexcept {
        return workers_enabled_;
    }

    [[nodiscard]] std::uint64_t worker_queue_push_failures() const noexcept {
        std::uint64_t total = 0;
        for (const auto& count : worker_queue_push_failures_) {
            total += count.load(std::memory_order_relaxed);
        }
        return total;
    }

    [[nodiscard]] double worker_queue_max_fill_ratio() const noexcept {
        double maximum = 0.0;
        if (!workers_enabled_) return maximum;
        for (const auto& state : worker_states_) {
            const double fill = state.queue.fill_ratio();
            if (fill > maximum) maximum = fill;
        }
        return maximum;
    }

    // Feed Handler ingress: A/B arbitration, gap/stale marking, hot-symbol detection, partition route.
    void on_feed_packet(md::hotpath::CanonicalEnvelope env,
                        std::uint8_t line_flag,
                        std::uint64_t now_ns) noexcept {
        const auto life = control_.lifecycle();
        if (life == md::control::PlatformLifecycleState::Draining ||
            life == md::control::PlatformLifecycleState::Stopped) [[unlikely]] {
            return;
        }
        (void)poll_recovery_updates();
        if (pending_count_ > 0 && now_ns >= oldest_pending_time() &&
            now_ns - oldest_pending_time() >= kReorderWaitNs) {
            process_oldest_pending();
            drain_contiguous_pending();
        }
        if (!sequence_initialized_) {
            arbitrator_.reset(env.header.venue_seq);
            sequence_initialized_ = true;
        }
        if (pending_count_ == 0 &&
            env.header.venue_seq == arbitrator_.next_expected_seq()) {
            arbitrator_.accept_expected(env.header.venue_seq, line_flag);
            if (recovery_tracker_.is_stale(env.header.instrument_id)) {
                env.header.flags |= md::hotpath::kFlagStale;
            }
            route_accepted_packet(env, now_ns);
            return;
        }
        const auto expected = arbitrator_.next_expected_seq();
        if (env.header.venue_seq < expected) {
            if (expected - env.header.venue_seq > kResyncDistance) {
                reset_feed_session(env.header.venue_seq);
            } else {
                return;
            }
        }
        if (env.header.venue_seq > arbitrator_.next_expected_seq() &&
            env.header.venue_seq - arbitrator_.next_expected_seq() > kResyncDistance) {
            reset_feed_session(env.header.venue_seq);
        }
        // Free a slot before handling a packet that has filled the reorder window.
        // Otherwise the first packet just outside the window is processed directly,
        // advances the expected sequence, and makes every buffered packet look stale.
        if (pending_count_ == kReorderCapacity) {
            process_oldest_pending();
            drain_contiguous_pending();
        }
        if (env.header.venue_seq > arbitrator_.next_expected_seq() &&
            env.header.venue_seq - arbitrator_.next_expected_seq() <= kReorderCapacity &&
            pending_count_ < kReorderCapacity) {
            if (!has_pending_sequence(env.header.venue_seq)) {
                if (pending_count_ == 0 || now_ns < pending_oldest_time_ns_) {
                    pending_oldest_time_ns_ = now_ns;
                }
                pending_[pending_count_++] = PendingPacket{env, line_flag, now_ns};
            }
            if (now_ns < oldest_pending_time() ||
                now_ns - oldest_pending_time() < kReorderWaitNs) return;
            process_oldest_pending();
        } else {
            process_ordered_packet(env, line_flag, now_ns);
        }
        drain_contiguous_pending();
        while (pending_count_ == kReorderCapacity) {
            process_oldest_pending();
            drain_contiguous_pending();
        }
    }

    void reset_feed_session(std::uint64_t initial_seq) noexcept {
        arbitrator_.reset(initial_seq);
        sequence_initialized_ = true;
        pending_count_ = 0;
        pending_oldest_time_ns_ = 0;
        last_replay_request_from_ = 0;
        last_replay_request_to_ = 0;
        last_replay_request_ns_ = 0;
    }

    void request_replay_range(std::uint64_t from_seq,
                              std::uint64_t to_seq,
                              std::uint64_t now_ns = 0,
                              bool retry = false) noexcept {
        if (to_seq < from_seq) return;
        const bool same_range = from_seq == last_replay_request_from_ &&
                                to_seq == last_replay_request_to_;
        if (same_range && !retry &&
            (last_replay_request_ns_ == 0 || now_ns == 0 ||
             now_ns >= last_replay_request_ns_)) return;
        (void)replay_client_.request_replay(md::recovery::ReplayRequest{
            .venue_id = venue_id_,
            .instrument_id = 0,
            .from_seq = from_seq,
            .to_seq = to_seq,
        });
        last_replay_request_from_ = from_seq;
        last_replay_request_to_ = to_seq;
        last_replay_request_ns_ = now_ns;
    }

    void on_replay_sequence_applied(std::uint64_t recovered_through_seq) noexcept {
        if (recovery_tracker_.is_stale(0)) wait_for_partition_workers_idle();
        (void)recovery_tracker_.clear_stale(0, recovered_through_seq);
    }

    void on_feed_heartbeat(std::uint64_t next_sequence) noexcept {
        if (!sequence_initialized_) {
            arbitrator_.reset(next_sequence);
            sequence_initialized_ = true;
            return;
        }
        const auto expected = arbitrator_.next_expected_seq();
        if (next_sequence > expected) {
            alerts_.on_sequence_gap();
            recovery_tracker_.mark_venue_stale(expected, next_sequence - 1);
            request_replay_range(expected, next_sequence - 1);
        }
    }

    [[nodiscard]] std::uint64_t next_expected_feed_sequence() const noexcept {
        return arbitrator_.next_expected_seq();
    }

    void poll_pending_reorder(std::uint64_t now_ns) noexcept {
        while (pending_count_ > 0 && now_ns >= oldest_pending_time() &&
               now_ns - oldest_pending_time() >= kReorderWaitNs) {
            process_oldest_pending();
            drain_contiguous_pending();
        }
    }

private:
    static constexpr std::size_t kReorderCapacity = 64;
    static constexpr std::uint64_t kResyncDistance = 1'000'000;
    static constexpr std::uint64_t kReorderWaitNs = 100'000;

    struct PendingPacket {
        md::hotpath::CanonicalEnvelope envelope{};
        std::uint8_t line_flag{0};
        std::uint64_t queued_ns{0};
    };

    [[nodiscard]] bool has_pending_sequence(std::uint64_t seq) const noexcept {
        for (std::size_t i = 0; i < pending_count_; ++i) {
            if (pending_[i].envelope.header.venue_seq == seq) return true;
        }
        return false;
    }

    [[nodiscard]] std::uint64_t oldest_pending_time() const noexcept {
        return pending_oldest_time_ns_;
    }

    void remove_pending_at(std::size_t index) noexcept {
        const auto removed_time = pending_[index].queued_ns;
        pending_[index] = pending_[--pending_count_];
        if (pending_count_ == 0) {
            pending_oldest_time_ns_ = 0;
            return;
        }
        if (removed_time == pending_oldest_time_ns_) {
            bool still_oldest = false;
            for (std::size_t i = 0; i < pending_count_; ++i) {
                if (pending_[i].queued_ns == pending_oldest_time_ns_) {
                    still_oldest = true;
                    break;
                }
            }
            if (!still_oldest) {
                pending_oldest_time_ns_ = pending_[0].queued_ns;
                for (std::size_t i = 1; i < pending_count_; ++i) {
                    if (pending_[i].queued_ns < pending_oldest_time_ns_) {
                        pending_oldest_time_ns_ = pending_[i].queued_ns;
                    }
                }
            }
        }
    }

    void process_oldest_pending() noexcept {
        if (pending_count_ == 0) return;
        std::size_t oldest = 0;
        for (std::size_t i = 1; i < pending_count_; ++i) {
            if (pending_[i].envelope.header.venue_seq < pending_[oldest].envelope.header.venue_seq) {
                oldest = i;
            }
        }
        const auto packet = pending_[oldest];
        remove_pending_at(oldest);
        process_ordered_packet(packet.envelope, packet.line_flag, packet.queued_ns);
    }

    void drain_contiguous_pending() noexcept {
        for (;;) {
            const auto expected = arbitrator_.next_expected_seq();
            std::size_t found = pending_count_;
            for (std::size_t i = 0; i < pending_count_; ++i) {
                if (pending_[i].envelope.header.venue_seq == expected) {
                    found = i;
                    break;
                }
            }
            if (found == pending_count_) return;
            const auto packet = pending_[found];
            remove_pending_at(found);
            process_ordered_packet(packet.envelope, packet.line_flag, packet.queued_ns);
        }
    }

    void process_ordered_packet(md::hotpath::CanonicalEnvelope env,
                                std::uint8_t line_flag,
                                std::uint64_t now_ns) noexcept {
        const std::uint64_t prev_expected = arbitrator_.next_expected_seq();
        const auto arb_res = arbitrator_.on_packet(env.header.venue_seq, line_flag);
        if (arb_res == md::hotpath::ArbResult::DuplicateDiscarded) [[unlikely]] {
            return;
        }
        if (arb_res == md::hotpath::ArbResult::GapDetected) [[unlikely]] {
            alerts_.on_sequence_gap();
            recovery_tracker_.mark_venue_stale(prev_expected, env.header.venue_seq - 1);
            request_replay_range(prev_expected, env.header.venue_seq - 1, now_ns);
            // Emit explicit GapNotice into partition before processing the post-gap packet.
            auto gap_env = md::recovery::make_gap_notice(
                env.header.instrument_id,
                venue_id_,
                prev_expected,
                env.header.venue_seq,
                env.header.ingest_ts_ns);
            route_and_process(gap_env, now_ns);
            env.header.flags |= md::hotpath::kFlagStale;
        }

        if (recovery_tracker_.is_stale(env.header.instrument_id)) [[unlikely]] {
            env.header.flags |= md::hotpath::kFlagStale;
        }
        route_accepted_packet(env, now_ns);
    }

    void route_accepted_packet(md::hotpath::CanonicalEnvelope env,
                               std::uint64_t now_ns) noexcept {
        // Single partition lookup reused for both hot-symbol migration check and dispatch.
        std::size_t pid = router_.resolve_partition(env.header.instrument_id, env.header.venue_seq);
        const auto rate = heatmap_.record(env.header.instrument_id, now_ns);
        if (rate > control_.hot_symbol_threshold() && pid < NumSharedPartitions) [[unlikely]] {
            const auto target_fast_lane = select_least_loaded_fast_lane();
            if (migrate_symbol(env.header.instrument_id, pid, target_fast_lane,
                               env.header.venue_seq)) {
                pid = router_.resolve_partition(env.header.instrument_id, env.header.venue_seq);
            }
        }
        process_on_partition(pid, env, now_ns);
    }

public:
    // Replay workers enqueue updates here; only the feed owner applies them to partitions.
    void on_recovery_reconciled(md::hotpath::CanonicalEnvelope recovered_snapshot,
                                std::uint64_t now_ns) noexcept {
        const auto instrument_id = recovered_snapshot.header.instrument_id;
        if (!recovery_tracker_.try_mark_recovery_pending(instrument_id)) return;
        if (!recovery_updates_.try_push(RecoveryUpdate{recovered_snapshot, now_ns})) {
            recovery_update_drops_.fetch_add(1, std::memory_order_relaxed);
            recovery_tracker_.cancel_recovery_pending(instrument_id);
        }
    }

    [[nodiscard]] std::size_t poll_recovery_updates() noexcept {
        std::size_t count = 0;
        RecoveryUpdate update{};
        while (recovery_updates_.try_pop(update)) {
            const auto instrument_id = update.snapshot.header.instrument_id;
            if (!recovery_tracker_.can_clear_stale(
                    instrument_id, update.snapshot.header.venue_seq)) {
                (void)recovery_tracker_.clear_stale(
                    instrument_id, update.snapshot.header.venue_seq);
                recovery_update_rejects_.fetch_add(1, std::memory_order_relaxed);
                continue;
            }
            update.snapshot.header.flags |=
                static_cast<std::uint8_t>(md::hotpath::kFlagRecovered | md::hotpath::kFlagSnapshot);
            route_and_process(update.snapshot, update.now_ns);
            if (workers_enabled_) {
                const auto pid = router_.resolve_partition(
                    instrument_id, update.snapshot.header.venue_seq);
                wait_for_partition_worker_idle(pid);
            }
            if (!recovery_tracker_.clear_stale(
                    instrument_id, update.snapshot.header.venue_seq)) {
                recovery_update_rejects_.fetch_add(1, std::memory_order_relaxed);
                continue;
            }
            ++count;
        }
        return count;
    }

    [[nodiscard]] std::uint64_t recovery_update_drops() const noexcept {
        return recovery_update_drops_.load(std::memory_order_relaxed);
    }

    [[nodiscard]] std::uint64_t recovery_update_rejects() const noexcept {
        return recovery_update_rejects_.load(std::memory_order_relaxed);
    }

    [[nodiscard]] std::uint64_t recovery_stale_table_overflows() const noexcept {
        return recovery_tracker_.stale_table_overflows();
    }

    // Drain distribution ring for M2M unconflated consumers + feed edge conflation for human UI.
    template <typename M2MEmitFn>
    std::size_t poll_distribution(std::size_t partition_idx,
                                  std::uint64_t now_ns,
                                  M2MEmitFn&& m2m_emit) noexcept {
        std::size_t count = 0;
        md::hotpath::CanonicalEnvelope env{};
        while (dist_rings_[partition_idx].try_pop(env)) {
            hops_.record_hops(
                env.header.exchange_ts_ns, env.header.ingest_ts_ns, now_ns, now_ns);
            m2m_emit(env);
            conflator_.on_event(env);
            ++count;
        }
        return count;
    }

    // Background archival poll across all partition archive rings.
    void poll_archival(std::uint64_t now_ns) noexcept {
        for (auto& agent : archive_agents_) {
            agent.poll_once(now_ns);
        }
    }

    void poll_archival_partition(std::size_t partition_idx, std::uint64_t now_ns) noexcept {
        archive_agents_[partition_idx].poll_once(now_ns);
    }

    bool try_flush_all_archival(std::uint64_t now_ns) noexcept {
        bool all_ok = true;
        for (auto& agent : archive_agents_) {
            if (!agent.try_flush(now_ns)) {
                all_ok = false;
            }
        }
        return all_ok;
    }

    // Applies NUMA / CPU-pinning policy for a given partition thread at startup.
    bool bind_partition_affinity(std::size_t partition_idx,
                                 IThreadPinningPolicy& policy,
                                 std::int32_t numa_node = -1,
                                 std::int32_t base_core = -1) const noexcept {
        if (partition_idx >= kTotalPartitions) return false;
        const bool is_fast = partition_idx >= kFirstFastLaneIdx;
        return policy.apply_current_thread(make_partition_affinity(
            static_cast<std::uint32_t>(partition_idx), is_fast, numa_node, base_core));
    }

    // Wait-free L2+LVC snapshot read for off-hot-path query threads.
    [[nodiscard]] bool read_book_snapshot(
        std::uint64_t instrument_id,
        std::uint64_t venue_seq,
        md::hotpath::CanonicalEnvelope& out_env,
        md::hotpath::OrderBookL2<5>& out_book) const noexcept {
        const std::size_t pid = router_.resolve_partition(instrument_id, venue_seq);
        return partitions_[pid].read_book_snapshot(instrument_id, out_env, out_book);
    }

    [[nodiscard]] md::hotpath::PartitionFanoutMetrics partition_metrics(
        std::size_t partition_idx) const noexcept {
        return partitions_[partition_idx].fanout_metrics();
    }

    [[nodiscard]] std::uint64_t archive_buffered_events() const noexcept {
        std::uint64_t total = 0;
        for (const auto& agent : archive_agents_) total += agent.buffered_events();
        return total;
    }

    [[nodiscard]] std::uint64_t lvc_insert_failures() const noexcept {
        std::uint64_t total = 0;
        for (const auto& partition : partitions_) {
            total += partition.lvc_insert_failures();
        }
        return total;
    }

    [[nodiscard]] std::size_t resolve_partition_for(std::uint64_t instrument_id,
                                                    std::uint64_t venue_seq) const noexcept {
        return router_.resolve_partition(instrument_id, venue_seq);
    }

    [[nodiscard]] md::control::ControlPlane& control() noexcept { return control_; }
    [[nodiscard]] md::dist::EntitlementsCache<MaxInstruments>& entitlements() noexcept {
        return entitlements_;
    }
    [[nodiscard]] md::dist::DistributionGateway<MaxInstruments>& gateway() noexcept {
        return gateway_;
    }
    [[nodiscard]] md::dist::ConflationEngine<MaxInstruments>& conflator() noexcept {
        return conflator_;
    }
    [[nodiscard]] md::archive::BackgroundUploadAgent<RingCap, MaxSegmentEvents>& archive_agent(
        std::size_t partition_idx = 0) noexcept {
        return archive_agents_[partition_idx];
    }
    [[nodiscard]] const md::recovery::InstrumentRecoveryTracker<MaxInstruments>& recovery_tracker()
        const noexcept {
        return recovery_tracker_;
    }
    // Graceful shutdown: halts ingress, drains all distribution & archival rings,
    // flushes conflated human snapshots and archival segments, and marks Stopped when empty.
    template <typename M2MEmitFn, typename ConflatedEmitFn>
    DrainReport graceful_shutdown_drain(std::uint64_t now_ns,
                                          M2MEmitFn&& m2m_emit,
                                          ConflatedEmitFn&& conflated_emit) noexcept {
        control_.set_lifecycle(md::control::PlatformLifecycleState::Draining);
        wait_for_partition_workers_idle();
        (void)poll_recovery_updates();
        DrainReport report{};

        for (std::size_t p = 0; p < kTotalPartitions; ++p) {
            report.dist_events_drained += poll_distribution(p, now_ns, m2m_emit);
        }

        report.conflated_flushed =
            conflator_.flush_due(now_ns + conflator_.interval_ns(), conflated_emit);

        const std::uint64_t before_arch = telemetry().archive_stats.events_consumed;
        constexpr std::size_t kMaxDrainPasses = RingCap / MaxSegmentEvents + 4;
        for (std::size_t pass = 0; pass < kMaxDrainPasses; ++pass) {
            bool any_pending = false;
            for (std::size_t p = 0; p < kTotalPartitions; ++p) {
                if (!archive_rings_[p].empty()) {
                    any_pending = true;
                }
                archive_agents_[p].poll_once(now_ns);
            }
            if (!any_pending) break;
        }

        report.all_archival_flushed = try_flush_all_archival(now_ns);
        const std::uint64_t after_arch = telemetry().archive_stats.events_consumed;
        report.archive_events_drained = after_arch - before_arch;

        bool all_empty = true;
        for (std::size_t p = 0; p < kTotalPartitions; ++p) {
            if (!dist_rings_[p].empty() || !archive_rings_[p].empty()) {
                all_empty = false;
                break;
            }
        }
        report.all_rings_empty = all_empty;

        if (report.all_rings_empty && report.all_archival_flushed) {
            control_.set_lifecycle(md::control::PlatformLifecycleState::Stopped);
        }
        return report;
    }

    [[nodiscard]] const md::hotpath::MultiHopLatencyTracker& latency_tracker() const noexcept {
        return hops_;
    }

    [[nodiscard]] md::control::HealthStatus health_status() const noexcept {
        double max_dist = 0.0;
        double max_arch = 0.0;
        md::archive::ArchiveTelemetry agg_arch{};
        collect_ring_and_archive_stats(max_dist, max_arch, agg_arch);
        auto health = control_.check_health(alerts_, agg_arch, max_dist, max_arch);
        health.degraded = health.degraded || lvc_insert_failures() != 0 ||
                          recovery_tracker_.stale_table_overflows() != 0 ||
                          worker_queue_max_fill_ratio() >= 0.95;
        return health;
    }

    [[nodiscard]] md::control::PlatformTelemetrySnapshot telemetry() const noexcept {
        double max_dist = 0.0;
        double max_arch = 0.0;
        md::archive::ArchiveTelemetry agg_arch{};
        collect_ring_and_archive_stats(max_dist, max_arch, agg_arch);
        return control_.collect_telemetry(alerts_, hops_, agg_arch, max_dist, max_arch);
    }

private:
    void collect_ring_and_archive_stats(double& max_dist,
                                        double& max_arch,
                                        md::archive::ArchiveTelemetry& agg_arch) const noexcept {
        max_dist = 0.0;
        max_arch = 0.0;
        agg_arch = {};
        for (std::size_t i = 0; i < kTotalPartitions; ++i) {
            const double d = dist_rings_[i].fill_ratio();
            const double a = archive_rings_[i].fill_ratio();
            if (d > max_dist) max_dist = d;
            if (a > max_arch) max_arch = a;
            const auto st = archive_agents_[i].telemetry();
            agg_arch.events_consumed += st.events_consumed;
            agg_arch.segments_flushed += st.segments_flushed;
            agg_arch.bytes_uploaded += st.bytes_uploaded;
            agg_arch.upload_failures += st.upload_failures;
            agg_arch.rate_limit_deferrals += st.rate_limit_deferrals;
        }
    }

    [[nodiscard]] std::uint32_t select_least_loaded_fast_lane() const noexcept {
        std::size_t best_idx = kFirstFastLaneIdx;
        std::uint64_t best_load = partitions_[kFirstFastLaneIdx].fanout_metrics().events_processed;
        for (std::size_t i = kFirstFastLaneIdx + 1; i < kTotalPartitions; ++i) {
            const auto load = partitions_[i].fanout_metrics().events_processed;
            if (load < best_load) {
                best_load = load;
                best_idx = i;
            }
        }
        return static_cast<std::uint32_t>(best_idx);
    }

    void route_and_process(const md::hotpath::CanonicalEnvelope& env,
                           std::uint64_t now_ns) noexcept {
        const std::size_t pid =
            router_.resolve_partition(env.header.instrument_id, env.header.venue_seq);
        process_on_partition(pid, env, now_ns);
    }

    void process_on_partition(std::size_t pid,
                              const md::hotpath::CanonicalEnvelope& env,
                              std::uint64_t now_ns) noexcept {
        bool dist_ok = true;
        if (workers_enabled_) {
            if constexpr (NumFastLanePartitions > 1) {
                if (pid >= kFirstFastLaneIdx &&
                    worker_states_[pid].queue.fill_ratio() >= 0.90) [[unlikely]] {
                    alerts_.on_fast_lane_overload();
                    const auto alt = select_least_loaded_fast_lane();
                    if (alt != pid && migrate_symbol(env.header.instrument_id, pid, alt,
                                                     env.header.venue_seq)) {
                        pid = router_.resolve_partition(env.header.instrument_id,
                                                        env.header.venue_seq);
                    }
                }
            }
            auto& state = worker_states_[pid];
            const PartitionWorkItem item{env, now_ns};
            bool pressure_recorded = false;
            while (!state.queue.try_push(item)) {
                if (!pressure_recorded) {
                    worker_queue_push_failures_[pid].fetch_add(1, std::memory_order_relaxed);
                    pressure_recorded = true;
                }
                std::this_thread::yield();
            }
            // A full worker queue applies upstream backpressure; the event is still queued.
            state.outstanding.fetch_add(1, std::memory_order_release);
            state.wake.release();
        } else {
            dist_ok = partitions_[pid].process(env, now_ns);
        }
        if (!dist_ok) [[unlikely]] {
            alerts_.on_edge_backpressure();
        }
        if (!workers_enabled_ && pid >= kFirstFastLaneIdx &&
            (!dist_ok || dist_rings_[pid].fill_ratio() >= 0.90)) [[unlikely]] {
            alerts_.on_fast_lane_overload();
            if constexpr (NumFastLanePartitions > 1) {
                const auto alt = select_least_loaded_fast_lane();
                if (alt != pid && dist_rings_[alt].fill_ratio() < 0.75) {
                    (void)control_.trigger_migration(
                        router_, alerts_, env.header.instrument_id, alt, env.header.venue_seq);
                }
            }
        }
    }

    void wait_for_partition_worker_idle(std::size_t pid) noexcept {
        if (!workers_enabled_ || pid >= kTotalPartitions) return;
        auto& outstanding = worker_states_[pid].outstanding;
        while (outstanding.load(std::memory_order_acquire) != 0) {
            std::this_thread::yield();
        }
    }

    bool migrate_symbol(std::uint64_t instrument_id,
                        std::size_t source_partition,
                        std::size_t target_partition,
                        std::uint64_t cutoff_venue_seq) noexcept {
        if (source_partition == target_partition ||
            target_partition < kFirstFastLaneIdx || target_partition >= kTotalPartitions ||
            !control_.trigger_migration(router_, alerts_, instrument_id,
                                        static_cast<std::uint32_t>(target_partition),
                                        cutoff_venue_seq)) {
            return false;
        }
        if (workers_enabled_) {
            wait_for_partition_worker_idle(source_partition);
            wait_for_partition_worker_idle(target_partition);
        }
        md::hotpath::CanonicalEnvelope handoff_env{};
        md::hotpath::OrderBookL2<5> handoff_book{};
        if (partitions_[source_partition].read_book_snapshot(
                instrument_id, handoff_env, handoff_book)) {
            (void)partitions_[target_partition].import_book_snapshot(handoff_env, handoff_book);
        }
        router_.complete_migration(instrument_id,
                                   partitions_[source_partition].partition_seq());
        return true;
    }

    template <std::size_t... Is>
    static auto make_partitions(
        std::array<md::hotpath::SpscRingBuffer<md::hotpath::CanonicalEnvelope, RingCap>,
                   kTotalPartitions>& dist_rings,
        std::array<md::hotpath::SpscRingBuffer<md::hotpath::CanonicalEnvelope, RingCap>,
                   kTotalPartitions>& arch_rings,
        std::index_sequence<Is...>) noexcept {
        return std::array<md::hotpath::TickerPlantPartition<RingCap, MaxInstruments>,
                          kTotalPartitions>{
            md::hotpath::TickerPlantPartition<RingCap, MaxInstruments>(
                Is, dist_rings[Is], arch_rings[Is])...};
    }

    template <std::size_t... Is>
    static auto make_archive_agents(
        std::array<md::hotpath::SpscRingBuffer<md::hotpath::CanonicalEnvelope, RingCap>,
                   kTotalPartitions>& arch_rings,
        md::archive::IObjectSink& sink,
        std::uint64_t max_arch_bps,
        std::uint64_t max_arch_iops,
        std::index_sequence<Is...>) noexcept {
        return std::array<md::archive::BackgroundUploadAgent<RingCap, MaxSegmentEvents>,
                          kTotalPartitions>{
            md::archive::BackgroundUploadAgent<RingCap, MaxSegmentEvents>(
                arch_rings[Is], sink, max_arch_bps, max_arch_iops)...};
    }

    std::uint32_t venue_id_;
    md::recovery::IReplayClient& replay_client_;
    md::hotpath::ABArbitrator arbitrator_{1};
    bool sequence_initialized_{false};
    std::array<PendingPacket, kReorderCapacity> pending_{};
    std::size_t pending_count_{0};
    std::uint64_t pending_oldest_time_ns_{0};
    md::recovery::InstrumentRecoveryTracker<MaxInstruments> recovery_tracker_{};
    RecoveryUpdateQueue<64> recovery_updates_{};
    std::atomic<std::uint64_t> recovery_update_drops_{0};
    std::atomic<std::uint64_t> recovery_update_rejects_{0};
    md::hotpath::SymbolRateHeatmap<MaxInstruments> heatmap_{};
    md::hotpath::HotSymbolRouter<64> router_;
    md::hotpath::AlertCounters alerts_{};
    md::hotpath::MultiHopLatencyTracker hops_{};
    md::control::ControlPlane control_;
    md::dist::EntitlementsCache<MaxInstruments> entitlements_{};
    md::dist::DistributionGateway<MaxInstruments> gateway_;
    md::dist::ConflationEngine<MaxInstruments> conflator_{100'000'000ULL};

    std::array<md::hotpath::SpscRingBuffer<md::hotpath::CanonicalEnvelope, RingCap>,
               kTotalPartitions> dist_rings_{};
    std::array<md::hotpath::SpscRingBuffer<md::hotpath::CanonicalEnvelope, RingCap>,
               kTotalPartitions> archive_rings_{};
    std::array<md::hotpath::TickerPlantPartition<RingCap, MaxInstruments>, kTotalPartitions>
        partitions_ = make_partitions(
            dist_rings_, archive_rings_, std::make_index_sequence<kTotalPartitions>{});

    std::array<md::archive::BackgroundUploadAgent<RingCap, MaxSegmentEvents>, kTotalPartitions>
        archive_agents_;
    std::array<PartitionWorkerState, kTotalPartitions> worker_states_{};
    std::array<std::atomic<std::uint64_t>, kTotalPartitions> worker_queue_push_failures_{};
    std::atomic<bool> worker_stop_requested_{false};
    bool worker_start_attempted_{false};
    bool workers_enabled_{false};
    std::uint64_t last_replay_request_from_{0};
    std::uint64_t last_replay_request_to_{0};
    std::uint64_t last_replay_request_ns_{0};
};

}  // namespace md::platform
