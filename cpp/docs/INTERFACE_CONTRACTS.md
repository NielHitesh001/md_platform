# Market Data Platform — Interface Contracts & Hot-Path Freeze

This document freezes the core binary, memory, and extension-point contracts for the C++20 Ultra-Low-Latency Market Data Platform (`cpp/include/`). All future extensions (new venues, cloud object sinks, deep-history readers, and multi-host transports) **must** adhere to these invariants.

---

## 1. Global Hot-Path Invariants

1. **Zero Dynamic Allocation**: No `new`, `malloc`, `std::vector` growth, or `std::string` allocation on any real-time thread (`FeedHandler`, `TickerPlantPartition`, `DistributionFanoutBus`) after startup construction.
2. **Single-Writer Ownership**: Every `instrument_id` is owned by exactly one `TickerPlantPartition` at any point in time. Cross-partition migration (`HotSymbolRouter::begin_migration` / `complete_migration`) is strictly sequence-preserving around `cutoff_venue_seq`.
3. **No Silent Drops or Reordering**: `TickerPlantPartition::process()` never drops events from `LatestValueCache` or `partition_seq`. Back-pressure is signalled only at the distribution edge (`dist_ring_.try_push() == false`).
4. **Unconflated M2M Isolation**: `ConflationEngine` operates exclusively on the edge consumer copy; M2M consumers (`DistributionFanoutBus::publish_unconflated`) never observe conflated events.
5. **Compiler Baseline**: All headers must compile cleanly under `-std=c++20 -O3 -Wall -Wextra -Werror`.

---

## 2. Canonical Envelope Contract (`marketdata_hotpath.hpp`)

- `CanonicalHeader`: 48 bytes, `alignas(8)`, `std::is_trivially_copyable_v`.
  - Fixed-point prices in `1e-9` units (`price_ns`).
  - Dual PTP timestamps: `exchange_ts_ns` and `ingest_ts_ns`.
  - Sequence tracking: `venue_seq` (arbitrated A/B) and `partition_seq` (per-partition monotonic).
  - Explicit state flags: `kFlagLineA`, `kFlagLineB`, `kFlagRecovered`, `kFlagStale`.
- `CanonicalEnvelope`: Cache-line aligned (`alignas(64)`), trivially copyable, 64-byte inline payload buffer.

---

## 3. Frozen Extension Interfaces

| Boundary | Interface | Header | Threading / Allocation Contract |
| :--- | :--- | :--- | :--- |
| **Venue Feeds** | `md::adapters::IVenueProtocolAdapter` | [venue_adapter.hpp](file:///Volumes/Niel/Market%20Data%20Collection%20Engine./cpp/include/venue_adapter.hpp) | `noexcept`, zero-alloc `decode_next()` producing `CanonicalEnvelope`. |
| **Gap Recovery** | `md::recovery::IReplayClient` | [recovery_engine.hpp](file:///Volumes/Niel/Market%20Data%20Collection%20Engine./cpp/include/recovery_engine.hpp) | Non-blocking `request_replay()` trigger; out-of-band TCP reconciliation calls `on_recovery_reconciled()`. |
| **Cloud Archival** | `md::archive::IObjectSink` / `IS3Transport` | [archive_agent.hpp](file:///Volumes/Niel/Market%20Data%20Collection%20Engine./cpp/include/archive_agent.hpp), [s3_object_sink.hpp](file:///Volumes/Niel/Market%20Data%20Collection%20Engine./cpp/include/s3_object_sink.hpp) | Cold-path only, invoked exclusively by `BackgroundUploadAgent` under token-bucket rate limits. |
| **Deep History** | `md::query::IArchiveHistoryReader` | [query_path.hpp](file:///Volumes/Niel/Market%20Data%20Collection%20Engine./cpp/include/query_path.hpp) | Off-hot-path reader; writes into caller-provided `CanonicalEnvelope*` buffer. |
| **Distribution** | `md::dist::IDistributionTransport` / `IWireSender` | [distribution_transport.hpp](file:///Volumes/Niel/Market%20Data%20Collection%20Engine./cpp/include/distribution_transport.hpp) | `noexcept`, zero-alloc `publish()`; returns `Ok`, `Backpressure`, or `Disconnected`. |
| **CPU / NUMA** | `md::platform::IThreadPinningPolicy` | [numa_topology.hpp](file:///Volumes/Niel/Market%20Data%20Collection%20Engine./cpp/include/numa_topology.hpp) | Applied at thread startup via `deploy_startup_config()` or `bind_partition_affinity()`. |
| **Control & Config** | `md::control::ControlPlane` / `md::config::PlatformConfig` | [control_plane.hpp](file:///Volumes/Niel/Market%20Data%20Collection%20Engine./cpp/include/control_plane.hpp), [platform_config.hpp](file:///Volumes/Niel/Market%20Data%20Collection%20Engine./cpp/include/platform_config.hpp) | Startup config is fixed-size; runtime mutations go exclusively through `ControlPlane`. |

---

## 4. Versioning & Compatibility Policy ([platform_version.hpp](file:///Volumes/Niel/Market%20Data%20Collection%20Engine./cpp/include/platform_version.hpp))

- **Library SemVer** (`kLibraryVersion` = `MAJOR.MINOR.PATCH`): Tracks the C++20 header-only library and `md_runtime` releases.
- **Frozen Contract Version** (`kContractVersion` = `CONTRACT_MAJOR.CONTRACT_MINOR`, `kCanonicalWireVersion`): Tracks binary layout, frozen extension-point signatures, and hot-path invariants. Extensions can check compatibility at compile time via `md::version::is_contract_compatible(major, minor)`.

| Change Category | Bump Required | Examples |
| :--- | :--- | :--- |
| **Breaking** | `CONTRACT_MAJOR` + `MAJOR` (+ new ADR) | Changing `CanonicalHeader`/`CanonicalEnvelope` size, alignment, or `MsgFlags`; altering or removing frozen interface virtual signatures; relaxing zero-alloc, single-writer, or unconflated M2M invariants. |
| **Additive / Non-Breaking** | `MINOR` (and `CONTRACT_MINOR` if adding optional cold-path fields/APIs) | New venue adapters (`IVenueProtocolAdapter`) or cloud sinks (`IS3Transport`); new `ConfigError` values appended at the end; new Prometheus metrics or `/healthz` fields; new tests. |
| **Patch / Internal** | `PATCH` | Bug fixes, documentation updates, or hot-path micro-optimizations that preserve all contracts and pass `python3 cpp/tests/run_regression_suite.py`. |
