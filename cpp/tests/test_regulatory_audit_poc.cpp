#include "marketdata_pipeline.hpp"
#include "regulatory_audit_poc.hpp"

#include <cassert>
#include <cstdint>
#include <iostream>
#include <memory>

using namespace md::hotpath;
using namespace md::archive;
using namespace md::recovery;
using namespace md::platform;
using namespace md::extensions;

namespace {

class CountingSink final : public IObjectSink {
public:
    bool put_segment(std::uint64_t, const std::byte*, std::size_t) noexcept override {
        ++segments;
        return true;
    }
    std::uint64_t segments{0};
};

class FailOnceSink final : public IObjectSink {
public:
    bool put_segment(std::uint64_t, const std::byte*, std::size_t) noexcept override {
        return calls++ > 0;
    }
    std::uint64_t calls{0};
};

class NullReplay final : public IReplayClient {
public:
    bool request_replay(const ReplayRequest&) noexcept override { return true; }
};

CanonicalEnvelope make_event(std::uint64_t inst,
                             std::uint64_t seq,
                             std::uint64_t exch_ts_ns,
                             std::uint64_t ingest_ts_ns) noexcept {
    CanonicalEnvelope env{};
    env.header.msg_type = MsgType::EquityL3;
    env.header.asset_class = AssetClass::Equity;
    env.header.instrument_id = inst;
    env.header.venue_seq = seq;
    env.header.exchange_ts_ns = exch_ts_ns;
    env.header.ingest_ts_ns = ingest_ts_ns;
    env.set_payload(EquityL3Payload{
        .order_id = seq,
        .price_ns = 100'000'000'000LL,
        .size = 10,
        .side = 0,
        .action = 0,
        .reserved = 0,
    });
    return env;
}

void test_regulatory_audit_cold_path_isolation() {
    CountingSink raw_sink;
    Rts25ClockAuditHook<64> audit_hook(/*max_allowed_skew_ns=*/50'000ULL);
    AuditingObjectSink audited_sink(raw_sink, audit_hook);
    NullReplay replay;

    using PlatformT = MarketDataPlatform<1, 64, 64, 4, 1>;
    auto platform = std::make_unique<PlatformT>(
        audited_sink, replay, /*venue_id=*/1, /*hot_threshold=*/10'000, 1'000'000'000ULL, 1'000'000ULL);

    // Normal events within 50us RTS 25 clock skew
    platform->on_feed_packet(make_event(10, 1, 1'000'000, 1'005'000), kFlagLineA, 1'005'500);
    platform->on_feed_packet(make_event(10, 2, 2'000'000, 2'005'000), kFlagLineA, 2'005'500);

    // Hot-path M2M delivery happens immediately; audit hook has NOT been invoked on hot path.
    std::size_t m2m_count = 0;
    for (std::size_t p = 0; p < PlatformT::kTotalPartitions; ++p) {
        m2m_count += platform->poll_distribution(p, 2'006'000, [](const CanonicalEnvelope&) {});
    }
    assert(m2m_count == 2);
    assert(audit_hook.stats().total_records == 0);  // Strictly off the hot path

    // Gap (seq 2 -> 4) with clock skew > 50us (200us) + recovery
    platform->on_feed_packet(make_event(10, 4, 3'000'000, 3'200'000), kFlagLineA, 3'200'500);
    platform->poll_pending_reorder(4'200'500);
    platform->on_recovery_reconciled(make_event(10, 4, 3'500'000, 3'501'000), 3'501'500);
    assert(platform->poll_recovery_updates() == 1);

    // Flush archival on cold thread -> AuditingObjectSink invokes Rts25ClockAuditHook
    platform->poll_archival(1'000'000'000ULL);
    platform->poll_archival(2'000'000'000ULL);
    assert(platform->try_flush_all_archival(3'000'000'000ULL));
    assert(raw_sink.segments >= 1);

    // Events archived: 1, 2, GapNotice(4), 4(stale), 4(recovered) = 5
    const auto& st = audit_hook.stats();
    assert(st.total_records == 5);
    // Diagnostic arithmetic only: exchange/local clocks are not PTP-aligned,
    // so these values do not represent compliance-grade clock drift.
    assert(st.clock_drift_violations == 1);
    assert(st.max_observed_skew_ns == 200'000ULL);
    assert(st.stale_events >= 2);
    assert(st.recovered_events == 1);
}

void test_audit_sink_records_only_successful_uploads() {
    FailOnceSink downstream;
    Rts25ClockAuditHook<8> audit_hook(50'000);
    AuditingObjectSink sink(downstream, audit_hook);
    const auto env = make_event(42, 1, 1'000, 1'010);
    const auto* data = reinterpret_cast<const std::byte*>(&env);
    assert(!sink.put_segment(1, data, sizeof(env)));
    assert(audit_hook.stats().total_records == 0);
    assert(sink.put_segment(1, data, sizeof(env)));
    assert(audit_hook.stats().total_records == 1);
}

}  // namespace

int main() {
    test_regulatory_audit_cold_path_isolation();
    test_audit_sink_records_only_successful_uploads();
    std::cout << "All C++20 regulatory audit PoC checks passed!\n";
    return 0;
}
