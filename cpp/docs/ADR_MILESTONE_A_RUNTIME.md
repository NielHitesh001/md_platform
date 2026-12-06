# ADR: Milestone A Production Runtime Decisions

- **Status**: Accepted (Milestone A, `v1.0.0` / Contract `v1.0`)
- **Context**: `md_platform` must ship as a standalone, dependency-free C++20 runtime binary (`md_runtime`) with deterministic startup validation, health/metrics endpoints, and clean signal-driven shutdown while preserving all `v1.0` hot-path invariants and zero third-party runtime dependencies.

## Decision 1: Strict `key = value` Configuration Format

- **Choice**: Extend the existing `md::config::parse_config_kv` parser in [platform_config.hpp](file:///Volumes/Niel/Market%20Data%20Collection%20Engine./cpp/include/platform_config.hpp) with `parse_config_kv_detailed`, rejecting unknown keys (`UnknownConfigKey`) and duplicate non-`entitlement` keys (`DuplicateConfigKey`), and supporting dotted per-partition keys (`partition.<id>.cpu`, `partition.<id>.numa_node`).
- **Rationale**: Zero external parser dependencies (no TOML/YAML library needed), preserves backwards compatibility with existing `.conf` files, and prevents silent misconfiguration from typos or duplicate overrides.

## Decision 2: Embedded Dependency-Free POSIX HTTP/1.1 Server

- **Choice**: Implement [RuntimeHttpServer](file:///Volumes/Niel/Market%20Data%20Collection%20Engine./cpp/include/runtime_http_server.hpp) using POSIX `socket`/`bind`/`listen`/`poll`/`accept` on a dedicated cold-path thread with a self-pipe (`wake_pipe_`) for instant shutdown, binding to `127.0.0.1:9100` by default.
- **Rationale**: Avoids pulling in Boost.Beast, cpp-httplib, or CivetWeb; keeps the binary self-contained; binds to loopback by default to avoid accidental unauthenticated `0.0.0.0` exposure; never touches hot-path writer threads.

## Decision 3: Fail-Fast CPU/NUMA Pinning & Safety Validation

- **Choice**: Validate CPU bounds (`[0, host_cores - 1]`), core uniqueness across latency-critical partitions (unless `allow_overlapping_cores = true` or `--allow-overlapping-cores`), NUMA node alignment (`nic_numa` vs `effective_partition_numa`), and `contract_version == 1.0` in `validate_runtime_safety()` **before** creating `MarketDataPlatform` or starting threads.
- **Rationale**: Misconfigured affinity or contract mismatches must fail immediately with a specific non-zero exit code (`3`) rather than silently degrading tail latency in production. On platforms without sysfs NIC NUMA detection (e.g., macOS), `nic_numa == -1` emits an explicit warning when `numa_node >= 0` is configured.

## Decision 4: Two-Stage Signal-Driven Graceful Shutdown

- **Choice**: Install `sigaction` handlers for `SIGTERM` and `SIGINT` using a non-blocking self-pipe (`g_sig_pipe`) to wake the main ingest/control loop without busy-waiting. First signal initiates `platform->graceful_shutdown_drain(force_exit_timeout_ms * 1'000'000ULL, ...)` and stops `RuntimeHttpServer`. A second signal forces immediate exit via `std::_Exit(128 + sig)`.
- **Rationale**: Guarantees `/readyz` flips to `503` during drain, flushes distribution and archival rings cleanly within a bounded timeout, and provides an operator escape hatch if a downstream sink is wedged.
