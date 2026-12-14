# Market Data Platform — Interface Contracts & Hot-Path Freeze

This document freezes the core binary, memory, and extension-point contracts for the C++20 Ultra-Low-Latency Market Data Platform (`cpp/include/`). All future extensions (new venues, cloud object sinks, deep-history readers, and multi-host transports) **must** adhere to these invariants.

---

## 1. Global Hot-Path Invariants

1. **Allocation Design Goal**: The hot path uses fixed-capacity storage. `test_hotpath_allocations.cpp` verifies zero allocations during warmed SPSC push/pop, envelope construction, and partition fan-out. This bounded test does not prove zero allocation across every adapter, recovery, runtime, or library path; zero allocation remains a design goal beyond those measured paths.
2. **Single-Writer Ownership**: Every `instrument_id` is owned by exactly one `TickerPlantPartition` at any point in time. Cross-partition migration (`HotSymbolRouter::begin_migration` / `complete_migration`) is strictly sequence-preserving around `cutoff_venue_seq`.
3. **Sequencing and Observable Queue Pressure**: `TickerPlantPartition::process()` advances `partition_seq` for every processed event. The fixed-capacity latest-value cache can reject new instruments; that count is exported as `lvc_insert_failures_total`. Distribution and archival ring saturation can drop an enqueue; both paths increment counters, and the return value reports distribution enqueue failure.
4. **Unconflated M2M Isolation**: `ConflationEngine` operates exclusively on the edge consumer copy; M2M consumers (`DistributionFanoutBus::publish_unconflated`) never observe conflated events.
5. **Compiler Baseline**: All regression programs and the runtime compile cleanly under `-std=c++20 -O3 -Wall -Wextra -Werror -Wshadow -Wconversion -Wpedantic`.

---

## 2. Canonical Envelope Contract (`marketdata_hotpath.hpp`)

- `CanonicalHeader`: 48 bytes, `alignas(8)`, `std::is_trivially_copyable_v`.
  - Fixed-point prices in `1e-9` units (`price_ns`).
  - Dual PTP timestamps: `exchange_ts_ns` and `ingest_ts_ns`.
  - Sequence tracking: `venue_seq` (arbitrated A/B) and `partition_seq` (per-partition monotonic).
  - Explicit state flags: `kFlagLineA`, `kFlagLineB`, `kFlagRecovered`, `kFlagStale`.
- `CanonicalEnvelope`: Cache-line aligned (`alignas(64)`), trivially copyable, 64-byte inline payload buffer.
  - `EquityL3Payload` (40 bytes within the 64-byte inline payload buffer): includes `old_price_ns` and `old_size` so a single `action=1` (Modify/Replace) envelope can remove the replaced order's prior level contribution and add the new level contribution without splitting one MoldUDP64 sequence into two envelopes.

---

## 3. Frozen Extension Interfaces

| Boundary | Interface | Header | Threading / Allocation Contract |
| :--- | :--- | :--- | :--- |
| **Venue Feeds** | `md::adapters::IVenueProtocolAdapter` | [venue_adapter.hpp](../include/venue_adapter.hpp) | `noexcept`, fixed-size decode result; zero-allocation behavior is unmeasured. |
| **Gap Recovery** | `md::recovery::IReplayClient` | [recovery_engine.hpp](../include/recovery_engine.hpp) | `request_replay()` trigger; replay callbacks enqueue into a bounded mailbox, and the feed owner applies updates. The runtime implementation currently logs requests and does not perform TCP replay. |
| **Cloud Archival** | `md::archive::IObjectSink` / `IS3Transport` | [archive_agent.hpp](../include/archive_agent.hpp), [s3_object_sink.hpp](../include/s3_object_sink.hpp) | Cold-path interface under token-bucket limits; runtime transport currently rejects uploads. |
| **Deep History** | `md::query::IArchiveHistoryReader` | [query_path.hpp](../include/query_path.hpp) | Off-hot-path reader; writes into caller-provided `CanonicalEnvelope*` buffer. |
| **Distribution** | `md::dist::IDistributionTransport` / `IWireSender` | [distribution_transport.hpp](../include/distribution_transport.hpp) | `noexcept`, fixed-size publish interface; allocation behavior is unmeasured. |
| **CPU / NUMA** | `md::platform::IThreadPinningPolicy` | [numa_topology.hpp](../include/numa_topology.hpp) | On Linux, requested affinity applies only to the single runtime thread; macOS is validation-only, and no performance effect has been measured. There are no per-partition worker threads. |
| **Control & Config** | `md::control::ControlPlane` / `md::config::PlatformConfig` | [control_plane.hpp](../include/control_plane.hpp), [platform_config.hpp](../include/platform_config.hpp) | Startup config uses fixed-size storage; runtime mutations are intended to go through `ControlPlane`. |

---

## 4. Versioning & Compatibility Policy ([platform_version.hpp](../include/platform_version.hpp))

Concurrency behavior for recovery callbacks and LVC snapshot reads is documented in [ADR_RACE_FREE_RECOVERY.md](ADR_RACE_FREE_RECOVERY.md). It preserves the canonical envelope layout and wire version.

- **Library SemVer** (`kLibraryVersion` = `MAJOR.MINOR.PATCH`): Tracks the C++20 header-only library and `md_runtime` releases.
- **Frozen Contract Version** (`kContractVersion` = `CONTRACT_MAJOR.CONTRACT_MINOR`, `kCanonicalWireVersion`): Tracks binary layout, frozen extension-point signatures, and hot-path invariants. Extensions can check compatibility at compile time via `md::version::is_contract_compatible(major, minor)`.

| Change Category | Bump Required | Examples |
| :--- | :--- | :--- |
| **Breaking** | `CONTRACT_MAJOR` + `MAJOR` (+ new ADR) | Changing `CanonicalHeader`/`CanonicalEnvelope` size, alignment, or `MsgFlags`; altering or removing frozen interface virtual signatures; relaxing zero-alloc, single-writer, or unconflated M2M invariants. |
| **Additive / Non-Breaking** | `MINOR` (and `CONTRACT_MINOR` if adding optional cold-path fields/APIs) | New venue adapters (`IVenueProtocolAdapter`) or cloud sinks (`IS3Transport`); new `ConfigError` values appended at the end; new Prometheus metrics or `/healthz` fields; new tests. |
| **Patch / Internal** | `PATCH` | Bug fixes, documentation updates, or hot-path micro-optimizations that preserve all contracts and pass `python3 cpp/tests/run_regression_suite.py`. |
