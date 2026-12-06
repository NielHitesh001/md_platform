# Deployment & Runtime Packaging Guide

## 1. Library vs. Runtime Separation

- **Core Library (`cpp/include/`)**: Header-only C++20 (`md::hotpath`, `md::adapters`, `md::recovery`, `md::dist`, `md::archive`, `md::query`, `md::control`, `md::config`, `md::platform`). Contains zero `main()` entrypoints, zero OS-specific thread loops, and zero hot-path allocations.
- **Thin Runtime Layer (`cpp/src/md_runtime_main.cpp`)**: Parses startup configuration, wires cold-path transports (`IS3Transport`, `IReplayClient`, `IThreadPinningPolicy`), deploys affinities and entitlements, exposes health/metrics snapshots, and executes `graceful_shutdown_drain()` on exit.

## 2. Build Instructions

```bash
# Runtime binary
c++ -std=c++20 -O3 -Wall -Wextra -Werror -Icpp/include \
    cpp/src/md_runtime_main.cpp -o build/md_runtime

# Run with default config and Prometheus metrics output
./build/md_runtime --metrics

# Run with external key=value deployment config
./build/md_runtime --config /etc/md_platform/venue_equities.conf
```

## 3. Production Linux Core Pinning & NUMA Launch

For deterministic sub-microsecond hot-path latency on Linux:
1. Isolate hot-path cores in kernel boot args: `isolcpus=2-9 nohz_full=2-9 rcu_nocbs=2-9`.
2. Bind process memory to the NIC's local NUMA node:
   ```bash
   numactl --cpunodebind=0 --membind=0 ./build/md_runtime --config /etc/md_platform/venue.conf
   ```
3. Implement `md::platform::IThreadPinningPolicy` using `pthread_setaffinity_np` so `deploy_startup_config()` pins `TickerPlantShared` and `TickerPlantFastLane` threads to consecutive isolated cores starting at `base_core`.

## 4. Health & Metrics Endpoints

- **Liveness (`/healthz`)**: Poll `platform.health_status()` on the control-plane thread and format with `md::control::format_health_json(health, false, buf)`. Returns HTTP `200` while `lifecycle != Stopped`, HTTP `503` when `Stopped`.
- **Readiness (`/readyz`)**: Format with `md::control::format_health_json(health, true, buf)`. Returns HTTP `200` only when `lifecycle == Ready` and `max(dist_ring_fill, archive_ring_fill) < 0.95`; returns HTTP `503` during `Initializing`, `Draining`, `Stopped`, or ring saturation.
- **Prometheus (`/metrics`)**: Call `md::control::TelemetryExporter::export_snapshot(platform, prom_exporter)` on the control-plane HTTP scrape handler—never on real-time writer threads. Instantiate `PrometheusTextExporter<8192>(venue_id, /*emit_type_headers=*/true)` for labeled `venue_id="..."` exposition.

### Recommended Scrape Intervals & Alert Thresholds

| Signal / Endpoint | Recommended Interval | Warning Threshold | Critical / Page Threshold |
| :--- | :--- | :--- | :--- |
| `/healthz` (Liveness) | `5s` (`timeout: 1s`, `failureThreshold: 3`) | — | HTTP `503` or connection failure |
| `/readyz` (Readiness) | `2s` (`timeout: 1s`, `failureThreshold: 2`) | HTTP `503` for `> 4s` | HTTP `503` for `> 10s` |
| `/metrics` (Prometheus) | `5s` scrape interval | — | Scrape failure `> 15s` |
| `md_platform_max_dist_ring_fill_ratio` | `5s` | `>= 0.80` | `>= 0.95` |
| `md_platform_max_archive_ring_fill_ratio` | `5s` | `>= 0.85` | `>= 0.95` |
| `md_platform_edge_backpressure_drops_total` | `5s` | — | `increase(...[1m]) > 0` |
| `md_platform_fast_lane_overloads_total` | `5s` | `increase(...[1m]) > 0` | `increase(...[1m]) >= 10` |
| `md_platform_sequence_gaps_total` | `5s` | `increase(...[1m]) > 0` | `increase(...[5m]) >= 5` |
| `md_platform_archive_upload_failures_total` | `5s` | `increase(...[5m]) > 0` | `increase(...[5m]) >= 10` |

---

## 5. Failure Modes & Incident Response

| Failure Mode | Observable Signals | Immediate Impact | Recommended Response |
| :--- | :--- | :--- | :--- |
| **Sequence Gap / A-B Drop** | `sequence_gaps_total` increments; `GapNotice` + `kFlagStale` on M2M stream | Affected instrument marked stale until reconciled | Verify `IReplayClient` TCP replay connectivity; confirm `on_recovery_reconciled()` clears stale flag; check NIC ring drops (`ethtool -S`). |
| **Distribution Ring Saturation** | `max_dist_ring_fill_ratio >= 0.95`, `/readyz` returns `503`, `edge_backpressure_drops_total > 0` | Edge M2M ring drops; LVC & `partition_seq` remain intact | Inspect slow M2M/SHM consumer; increase `poll_distribution()` cadence or consumer core allocation; `/readyz` auto-recovers when fill drops `< 0.95`. |
| **Fast-Lane Overload** | `fast_lane_overloads_total` increments, `hot_symbol_migrations_total` increases | Hot symbol spills over to least-loaded fast-lane (`>= 0.90` fill) | Confirm `NumFastLanePartitions >= 2`; raise `hot_symbol_threshold` via `ControlPlane` or scale fast-lane partitions on next rollout. |
| **Archival S3 Failures** | `archive_upload_failures_total` increments, `health_degraded == 1` | Hot path & M2M unaffected; `graceful_shutdown_drain()` stays `Draining` | Check S3 endpoint/IAM/network; `BackgroundUploadAgent` retries with exponential backoff; do not `SIGKILL` while `Draining` if segments must flush. |
| **Graceful Drain Stall** | `lifecycle == Draining` (`2`) persists, `/readyz` `503` | Ingress halted; waiting on `archive_ring` or `dist_ring` | Drain M2M consumers and resolve S3 sink connectivity; `lifecycle` transitions to `Stopped` (`3`) once all rings and archival segments flush. |

---

## 6. Safe Configuration Rollout

1. **Pre-Flight Validation (Zero-Downtime Check)**:
   - Every config change is validated by `PlatformConfig::validate()` and `deploy_startup_config()` **before** any real-time threads or `MarketDataPlatform` instances start (invalid affinity, dangerous rate limits `< sizeof(CanonicalEnvelope)`, or partition mismatches fail fast with `exit(1)`).
2. **Live Control-Plane Mutations (No Restart Required)**:
   - `hot_symbol_threshold`: Update dynamically via `platform.control().set_hot_symbol_threshold(n)`.
   - Entitlement rules: Upsert wait-free via `platform.control().update_entitlement(platform.entitlements(), rule)`.
3. **Topology, Affinity, or Rate-Limit Changes (Rolling Restart)**:
   - Standby instance: boot with new `.conf`, verify `/healthz` (`200`) and `/readyz` (`200`).
   - Primary instance: call `graceful_shutdown_drain()` (shifts `/readyz` to `503`, halts ingress, flushes distribution/conflation/S3 segments, transitions to `Stopped`).
   - Swap traffic / DNS / multicast consumer onto the new primary only after `/readyz` is `200`.

---

## 7. Interpreting the Regression Suite

Run the full suite on every change:
```bash
python3 cpp/tests/run_regression_suite.py
```
- **Correctness Gate**: All `cpp/tests/test_*.cpp` suites and `md_runtime_main.cpp` must compile cleanly under `-std=c++20 -O3 -Wall -Wextra -Werror` and exit `0`.
- **Performance Gate**: Compares `ns/msg` against [regression_baselines.json](file:///Volumes/Niel/Market%20Data%20Collection%20Engine./cpp/tests/regression_baselines.json) (`default_max_regression_pct: 35.0%`):
  - `OK`: Measured `ns/msg` is within `+35.0%` of reference (negative delta = faster).
  - `REGRESS`: Latency exceeded reference by `> 35.0%`. On a noisy shared/laptop host, re-run once on an idle machine (or pinned cores on Linux) to rule out OS scheduling jitter; if persistent, profile hot-path changes before merging.
- **Updating Baselines**: Only run `--update-baselines` when deploying to new reference hardware or after an intentional, verified optimization.

---

## 8. Capacity Planning & Sizing Guidance

Based on measured C++20 `-O3` baselines (single-producer synthetic benchmarks on Apple Silicon arm64):

| Topology | Measured Throughput | Per-Message Cost | Typical Sizing Role |
| :--- | :--- | :--- | :--- |
| `2S+1F` (`0%` skew) | `~9.5M – 15.1M msgs/sec` | `~66 – 106 ns/msg` | Small/medium venue feed, dev/staging, or low-skew equities |
| `4S+2F` (`25%` skew) | `~16.5M – 18.5M msgs/sec` | `~54 – 61 ns/msg` | Production mid-cap equities / options feed with moderate hot symbols |
| `8S+4F` (`50%` skew) | `~23.7M – 26.7M msgs/sec` | `~37 – 42 ns/msg` | High-volume OPRA / futures / high-skew top-of-book venues |

- **CPU Core Budget**: Reserve `NumSharedPartitions + NumFastLanePartitions` isolated cores (`isolcpus`), plus `1` core for `FeedHandler`/UDP capture and `1`–`2` non-isolated cores for `BackgroundUploadAgent` + `ControlPlane` `/metrics` scraping.
- **Ring Buffer Sizing (`RingCap`)**: Each `CanonicalEnvelope` is `128` bytes (`2` cache lines). A `RingCap` of `65536` per partition consumes `8 MiB` per ring (`16 MiB` total for `dist_ring` + `archive_ring`), absorbing `~6.5 ms` of burst at `10M msgs/sec` per partition.
- **S3 Archival Bandwidth**: Size `archive_max_bytes_per_sec >= peak_msgs_per_sec * 128` bytes/sec (or post-compression segment size) so `archive_ring` drains faster than sustained market-open bursts.

---

## 9. Release Packaging & Artifacts

Produce a reproducible release tarball matching `kLibraryVersion` (`1.0.0`) and `kContractVersion` (`1.0`):

```bash
python3 cpp/tests/run_regression_suite.py
python3 cpp/scripts/package_release.py --out-dir build/release
```

Generated artifact layout (`md_platform-<lib>-contract-v<contract>.tar.gz`):
- `include/` — Header-only C++20 core & extension headers (`cpp/include/*.hpp`).
- `bin/md_runtime` — Compiled `-std=c++20 -O3` runtime binary (verified via `--version`).
- `docs/` — Architecture invariants, frozen interface contracts, and operational runbook.
- `MANIFEST.json` — Library/contract/wire versions, compiler flags, and per-file SHA-256 checksums.
