# ADR: Milestone A Runtime Decisions

> **Implementation follow-up (2026-12-16):** Per-partition bounded worker
> queues and Linux affinity are now implemented. The decision notes below
> record the original Milestone A state; hosted sanitizer checks are being
> rerun for this follow-up.

- **Status**: Historical decision record (Milestone A, `v1.0.0` / Contract `v1.0`); not current release qualification.
- **Context**: `md_platform` must ship as a standalone, dependency-free C++20 runtime binary (`md_runtime`) with deterministic startup validation, health/metrics endpoints, and clean signal-driven shutdown while preserving all `v1.0` hot-path invariants and zero third-party runtime dependencies.

## Decision 1: Strict `key = value` Configuration Format

- **Choice**: Extend the existing `md::config::parse_config_kv` parser in [platform_config.hpp](../include/platform_config.hpp) with `parse_config_kv_detailed`, rejecting unknown keys (`UnknownConfigKey`) and duplicate non-`entitlement` keys (`DuplicateConfigKey`), and supporting dotted per-partition keys (`partition.<id>.cpu`, `partition.<id>.numa_node`).
- **Rationale**: Zero external parser dependencies (no TOML/YAML library needed), preserves backwards compatibility with existing `.conf` files, and prevents silent misconfiguration from typos or duplicate overrides.

## Decision 2: Embedded Dependency-Free POSIX HTTP/1.1 Server

- **Choice**: Implement [RuntimeHttpServer](../include/runtime_http_server.hpp) using POSIX `socket`/`bind`/`listen`/`poll`/`accept` on a dedicated cold-path thread with a self-pipe (`wake_pipe_`) for prompt shutdown, binding to `127.0.0.1:9100` by default.
- **Rationale**: Avoids pulling in Boost.Beast, cpp-httplib, or CivetWeb; keeps the binary self-contained; binds to loopback by default; and runs on a cold-path thread. The endpoints do not implement authentication.

## Decision 3: Fail-Fast CPU/NUMA Assignment Validation

- **Choice**: Validate CPU bounds (`[0, host_cores - 1]`), core uniqueness across latency-critical partitions (unless `allow_overlapping_cores = true` or `--allow-overlapping-cores`), NUMA node alignment (`nic_numa` vs `effective_partition_numa`), and `contract_version == 1.0` in `validate_runtime_safety()` **before** creating `MarketDataPlatform` or starting threads.
- **Rationale**: Invalid core assignments or contract mismatches fail with a specific non-zero exit code (`3`). There are no per-partition worker threads. On Linux, requested affinity applies only to the single runtime thread; macOS is validation-only, and no performance effect has been measured. On platforms without sysfs NIC NUMA detection (e.g., macOS), `nic_numa == -1` emits a warning when `numa_node >= 0` is configured.

## Decision 4: Two-Stage Signal-Driven Graceful Shutdown

- **Choice**: Install `sigaction` handlers for `SIGTERM` and `SIGINT` using a self-pipe to wake the main ingest/control loop. The first signal calls `graceful_shutdown_drain()` with a monotonic timestamp and stops `RuntimeHttpServer`. A process watchdog enforces `force_exit_timeout_ms` and exits with code `6` if synchronous drain has not finished. A second signal forces immediate exit via `std::_Exit(128 + sig)`.
- **Rationale**: The watchdog bounds process lifetime, but a timeout is abrupt and does not establish that pending archive data was persisted. The second signal forces immediate exit via `std::_Exit(128 + sig)`.
