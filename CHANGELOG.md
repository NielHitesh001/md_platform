# Changelog

All notable changes to `md_platform` / `md_runtime` are documented in this file.

## [Unreleased]

### Fixed
- Sanitized HTTP adapter failures so provider URLs and query-string API keys are not included in exceptions.
- Added bounded retry handling for transport failures, HTTP 408, HTTP 429, and server errors.
- Added C++ concurrent recovery handoff, race-free LVC snapshots, explicit cache-capacity overflow metrics, and strict warning flags to the regression/package builds.
- Corrected the canonical header byte-size comment and the Python package version to match platform version 1.0.0.
- Made release gzip metadata deterministic and corrected performance/allocation/archival language where evidence was absent or runtime behavior used a no-op transport.
- Added point-in-time, FRED release fallback, and corporate-action edge case coverage, plus sanitizer CI jobs and repository security/contribution guidance.
- Enforced `force_exit_timeout_ms` with a process watchdog (timeout exit code 6), measured warmed ring/envelope/fan-out paths, and added per-partition Linux worker affinity.
- Added opt-in live-provider smoke tests, clang-tidy configuration/CI, and a macOS C++ CI job alongside Linux sanitizer coverage.

### Added
- Added optional total-return dividend adjustment columns, atomic year-partitioned Parquet compaction, SEC company-facts ingestion with filing-header acceptance timestamps converted from Eastern time to UTC, and an SEC ticker/exchange/CIK directory resolver.
- Added exchange-calendar session-close timestamps to newly ingested CSV/Tiingo daily bars and point-in-time filtering against those closes.
- Added bounded per-partition worker queues, worker-safe migration barriers, queue pressure metrics, and upstream backpressure.
- Connected runtime MoldUDP64 re-request sending and replay response ingestion. Raw packets are merged by sequence before ITCH decoding; local UDP loopback recovery covers simulated packet loss.

## [1.0.0] - 2026-12-06 (Contract v1.0, Wire v1)

### Added
- **Workstream 1 – Live Feed Ingestion Hardening** (`cpp/include/live_feed_ingest.hpp`, `cpp/tests/test_live_feed_ingest.cpp`):
  - Hardened `UdpDatagramSource` with explicit `errno` context, configurable `SO_RCVBUF` with effective read-back (`effective_rcvbuf_bytes()`), `SO_RXQ_OVFL` drop counter support on Linux (documented `0` fallback on macOS), and non-busy-wait `wait_readable()` + `request_stop()` wakeup pipe.
  - Strict MoldUDP64 header/count/payload bounds validation, explicit heartbeat (`msg_count == 0`) and end-of-session (`msg_count == 0xFFFF`) handling, and `IngestStats` counters.
  - Deterministic `LossyDatagramSource` supporting seeded random loss, configurable burst loss (`burst_length`, `burst_gap`), reordering, and duplication.
- **Workstream 2 – Production Runtime Hardening** (`cpp/src/md_runtime_main.cpp`, `cpp/include/platform_config.hpp`, `cpp/include/runtime_http_server.hpp`):
  - Full CLI (`--config`, `--cpu-affinity`, `--allow-overlapping-cores`, `--log-level`, `--metrics-port`, `--metrics-bind`, `--feed-bind`, `--feed-port`, `--feed-mcast`, `--feed-rcvbuf`, `--replay-file`, `--force-exit-timeout-ms`, `--metrics`, `--oneshot`, `--version`, `--help`).
  - Strict `parse_config_kv_detailed()` and `validate_runtime_safety()` blocking invalid/overlapping CPU cores, NUMA mismatches, and contract version mismatches.
  - Embedded cold-path HTTP server (`/healthz`, `/readyz`, `/metrics`) bound to `127.0.0.1:9100` by default.
  - `SIGTERM`/`SIGINT` graceful drain and second-signal forced exit.
- **Workstream 3 – Operational Readiness** (`cpp/docs/DEPLOYMENT_RUNTIME.md`, `cpp/config/venue_equities.conf`):
  - Deployment runbook with copy-pasteable startup/curl commands, failure diagnosis table, clean restart guide, metric alert thresholds, and deployment-readiness checklist. The bundled runtime does not include S3 upload, exchange replay, or OS CPU-affinity implementations.
- **Workstream 4 – Release Packaging & ADRs** (`cpp/scripts/package_release.py`, `cpp/docs/ADR_MILESTONE_A_RUNTIME.md`):
  - Reproducible release tarball `md_platform-1.0.0-contract-v1.0.tar.gz` with `include/`, `bin/md_runtime`, `config/`, `docs/`, `INSTALL.md`, `VERSION`, `MANIFEST`, and `MANIFEST.json`.

### Compatibility
- Preserves public Contract `v1.0` and Canonical Wire `v1` without breaking changes (all additions are backwards-compatible).
