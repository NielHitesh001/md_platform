# Deployment & Operational Runbook (`md_platform` / `md_runtime`)

## 1. Library vs. Runtime Separation

- **Core Library (`cpp/include/`)**: Header-only C++20 (`md::hotpath`, `md::adapters`, `md::recovery`, `md::dist`, `md::archive`, `md::query`, `md::control`, `md::config`, `md::platform`, `md::ingest`). Contains no `main()` entrypoint. The allocation result is: zero allocations observed in these paths under this counter. Exact exercised functions, counter mechanisms, and platform limits are in [ADR_HOTPATH_INVARIANTS.md](ADR_HOTPATH_INVARIANTS.md).
- **Thin Runtime Layer (`cpp/src/md_runtime_main.cpp`)**: Parses CLI flags and key=value configuration, validates CPU/NUMA assignments, wires UDP/recorded-feed ingestion, runs one bounded worker per compiled partition, serves `/healthz`, `/readyz`, `/metrics` on a cold-path thread, and drains on `SIGTERM`/`SIGINT`. Linux workers apply configured affinity; macOS runs them unpinned. S3 uploads use libcurl SigV4 and verify acknowledged objects with HEAD. Live MoldUDP64 re-requests use configured UDP endpoints and are locally loopback-tested.

---

## 2. Build Instructions

```bash
mkdir -p build
# shellcheck disable=SC2046
c++ -std=c++20 -O3 -Wall -Wextra -Werror -Wshadow -Wconversion -Wpedantic -Icpp/include \
    cpp/src/md_runtime_main.cpp $(curl-config --libs) -o build/md_runtime

# Verify version & contract metadata
./build/md_runtime --version
```

Expected output:
```text
md_runtime 1.0.0 (contract v1.0, wire v1)
```

---

## 3. Startup Command Examples

The runtime links against libcurl (7.75 or newer for SigV4). To enable archival,
set `s3_enabled = true`, configure `s3_bucket` and `s3_region`, and optionally set
`s3_endpoint_url` for a path-style compatible endpoint. Credentials come from
`AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, and optional `AWS_SESSION_TOKEN`;
they are never written to the runtime config or logs. Uploads are retried with
bounded exponential backoff and reported successful only after a signed HEAD
request confirms the object size. Leave `s3_enabled = false` for startup checks.

### 3.1 Minimal (Default Built-in Config, Standby Feed, HTTP on `127.0.0.1:9100`)

```bash
./build/md_runtime
```

For a non-blocking one-shot verification with Prometheus snapshot printed to stdout:
```bash
./build/md_runtime --oneshot --metrics
```

### 3.2 With External Configuration File

```bash
./build/md_runtime --config cpp/config/venue_equities.conf
```

### 3.3 With Live UDP Feed & CPU Assignment Validation

```bash
./build/md_runtime \
  --config cpp/config/venue_equities.conf \
  --cpu-affinity 0,1,2 \
  --feed-bind 127.0.0.1 \
  --feed-port 15000 \
  --feed-rcvbuf 4194304 \
  --log-level info
```

Each compiled partition runs on its own bounded-queue worker. On Linux, the worker applies the CPU assigned to that partition; on macOS, affinity remains unpinned. A full worker queue blocks feed ingestion until space is available and increments `partition_worker_queue_push_failures_total`. `--allow-overlapping-cores` relaxes CPU assignment validation.

### 3.4 With Recorded-Feed Replay

`--replay-file` reads a local capture. Captures use an exchange-neutral container around MoldUDP64 packets:

* Versioned `MDREC1\r\n` files contain repeated `[8-byte BE source timestamp in ns][4-byte BE packet length][MoldUDP64 datagram]` records. The runtime preserves each source timestamp as the packet ingress timestamp and uses timestamp deltas for playback pacing.
* Legacy files contain repeated `[4-byte BE packet length][MoldUDP64 datagram]` records. They remain supported without source timestamps or timestamp-based pacing.
* A zero or oversized length, truncated record, or decreasing timestamp in a versioned capture fails replay with exit code 2. Replay reads one record at a time and does not buffer the full capture.
* `--replay-speed <factor>` sets timestamped playback speed (for example, `2` runs at twice recorded speed). Send `SIGUSR1` to the process to pause or resume replay. Speed must be finite and greater than zero.

```bash
./build/md_runtime \
  --config cpp/config/venue_equities.conf \
  --replay-file build/sample_moldudp64.mdrec \
  --replay-speed 1.0 \
  --oneshot \
  --metrics
```

### 3.5 With Live MoldUDP64 Retransmission

Configure the feed and venue re-request endpoint in the key/value config. The
replay session string is padded to MoldUDP64's 10-byte session field; its
configured value must match the live feed session.

~~~ini
feed_bind_ip = 0.0.0.0
feed_port = 15000
replay_server_ip = 192.0.2.10
replay_port = 15001
replay_session = NASDAQTEST
~~~

Then start the runtime with that config. On a sequence gap, it sends a MoldUDP64
re-request and holds later feed datagrams before ITCH decoding. Replay datagrams
are read from the same UDP socket used to send the request, filtered to the
configured server, and merged with held feed packets by sequence. The hold window
retries requests every 5 ms and releases the oldest buffered packet after 25 ms
if replay has not filled the gap; the platform then marks the stream stale and
reports the unrecovered range. The local loopback integration test verifies this
request/response path. A real venue session, endpoint, and network policy still
need operator configuration and validation.

The versioned container is generic; exchange-specific packet decoding stays in the selected feed adapter. S3 archival wraps native `CanonicalEnvelope` records in an `MDSEG1` header with format version, byte order, record size, and count. Python's `marketdata process-s3-segment` imports MDSEG1 objects (little- and big-endian envelope fields) into DuckDB/Parquet, validates headers, aggregates ITCH executions into exchange-session OHLCV bars, runs quality checks, exports CSV/JSONL, and uploads verified artifacts under the selected output prefix. `marketdata recover-s3-prefix` replays uncheckpointed S3 segments idempotently. Format offsets and timestamp semantics are documented in [MDSEG1_FORMAT.md](MDSEG1_FORMAT.md). Exchange sequence recovery is implemented for MoldUDP64 over UDP; production venue access still requires a configured session, endpoint, and network authorization.

---

## 4. Verifying Health & Metrics After Start

Once `md_runtime` logs:
```text
[INFO] http_endpoints=http://127.0.0.1:9100 (/healthz, /readyz, /metrics)
```

Run the following `curl` checks:

### 4.1 Liveness (`/healthz`)

```bash
curl -fsS http://127.0.0.1:9100/healthz
```

Expected output (HTTP `200 OK`):
```json
{"status":"ok","lifecycle":"ready","live":true,"ready":true,"degraded":false,"fast_lane_overloads":0,"edge_backpressure_drops":0,"archive_upload_failures":0,"max_dist_ring_fill":0.0000,"max_archive_ring_fill":0.0000}
```

### 4.2 Readiness (`/readyz`)

```bash
curl -fsS http://127.0.0.1:9100/readyz
```

Expected output (HTTP `200 OK` when `lifecycle == ready`, feed is connected, ring fill `< 0.95`, and `unrecovered_gaps == 0`):
```json
{"status":"ok","lifecycle":"ready","live":true,"ready":true,"degraded":false,"fast_lane_overloads":0,"edge_backpressure_drops":0,"archive_upload_failures":0,"max_dist_ring_fill":0.0000,"max_archive_ring_fill":0.0000}
```

Returns HTTP `503 Service Unavailable` with `"ready":false` during `initializing`, `draining`, `stopped`, ring saturation (`>= 0.95`), disconnected UDP feed, or active unrecovered sequence gaps.

### 4.3 Prometheus Metrics (`/metrics`)

```bash
curl -fsS http://127.0.0.1:9100/metrics | head -n 25
```

Expected output (HTTP `200 OK`, `text/plain; version=0.0.4`):
```prometheus
# TYPE md_platform_health_live gauge
md_platform_health_live{venue_id="1"} 1.000000
# TYPE md_platform_health_ready gauge
md_platform_health_ready{venue_id="1"} 1.000000
# TYPE md_platform_health_degraded gauge
md_platform_health_degraded{venue_id="1"} 0.000000
# TYPE md_platform_lifecycle_state gauge
md_platform_lifecycle_state{venue_id="1"} 1.000000
# TYPE md_platform_max_dist_ring_fill_ratio gauge
md_platform_max_dist_ring_fill_ratio{venue_id="1"} 0.000000
# TYPE md_platform_max_archive_ring_fill_ratio gauge
md_platform_max_archive_ring_fill_ratio{venue_id="1"} 0.000000
# TYPE md_platform_sequence_gaps_total counter
md_platform_sequence_gaps_total{venue_id="1"} 0
```

---

## 5. Interpreting Key Prometheus Metrics & Alert Thresholds

| Metric | Meaning | Recommended Alert Threshold | Rationale |
| :--- | :--- | :--- | :--- |
| `md_platform_health_live` | `1` while process is alive and not `Stopped` | `== 0` for `> 10s` (Critical) | Indicates process is stopped or terminating. |
| `md_platform_health_ready` | `1` when `Ready`, feed connected, rings `< 0.95`, gaps `== 0` | `== 0` for `> 10s` (Critical) | Load balancer / consumer must route traffic away. |
| `md_platform_feed_connected` | `1` when UDP feed socket is bound or in standby | `== 0` for `> 5s` (Critical) | Feed socket failed or disconnected. |
| `md_platform_unrecovered_gaps` | Active unrecovered sequence gap count | `> 0` for `> 15s` (Critical) | Gap did not reconcile via replay within SLA; downstream book is stale. |
| `md_platform_sequence_gaps_total` | Cumulative detected sequence gaps | `increase(...[1m]) > 0` (Warn), `>= 5` in `5m` (Crit) | Indicates packet loss on NIC, switch, or OS receive buffer. |
| `md_platform_lvc_insert_failures_total` | New instruments rejected because the fixed LVC table is full | `increase(...[1m]) > 0` (Critical) | Snapshot and book queries are unavailable for affected instruments; increase `MaxInstruments` and rebuild. |
| `md_platform_partition_worker_queue_push_failures_total` | Worker queue filled and feed ingress waited before enqueueing | `increase(...[1m]) > 0` (Warn) | Feed processing is backpressured; review worker CPU assignment and input burst size. |
| `md_platform_ingest_parse_errors_total` | Malformed MoldUDP64 / ITCH datagrams rejected | `increase(...[1m]) > 0` (Warn) | Upstream framing corruption, wrong venue port, or protocol mismatch. |
| `md_platform_ingest_os_drops_total` | Kernel UDP socket drops (`SO_RXQ_OVFL` on Linux; `0` on macOS) | `increase(...[1m]) > 0` (Critical) | OS socket buffer overflowing; increase `feed_rcvbuf_bytes` / `rmem_max`. |
| `md_platform_max_dist_ring_fill_ratio` | Highest distribution ring fill (`0.0–1.0`) | `>= 0.80` (Warn), `>= 0.95` (Crit) | Edge consumers are lagging; at `0.95` `/readyz` flips to `503`. |
| `md_platform_max_archive_ring_fill_ratio` | Highest archival ring fill (`0.0–1.0`) | `>= 0.85` (Warn), `>= 0.95` (Crit) | S3 sink cannot keep up with ingress rate. |
| `md_platform_edge_backpressure_drops_total` | Messages dropped at slow edge M2M consumer | `increase(...[1m]) > 0` (Critical) | Downstream subscriber is dropping real-time ticks. |
| `md_platform_fast_lane_overloads_total` | Hot-symbol fast-lane spillovers (`>= 0.90` fill) | `increase(...[1m]) >= 10` (Crit) | Single symbol burst saturating fast lane; raise `hot_symbol_threshold` or add fast-lane partitions. |
| `md_platform_archive_upload_failures_total` | Failed S3 segment uploads after retries | `increase(...[5m]) >= 10` (Crit) | Check S3 endpoint/IAM/network; archival durability at risk. |

---

## 6. Linux Core Isolation Guidance (Limited Runtime Application)

These host settings may help a pinned-worker deployment. The runtime applies configured CPU affinity to partition workers on Linux, but does not apply NUMA memory binding. macOS runs workers without CPU pinning. Measure the implementation on the target host before setting an SLA:
1. Isolate hot-path cores in kernel boot args: `isolcpus=2-9 nohz_full=2-9 rcu_nocbs=2-9`.
2. Bind process memory to the NIC's local NUMA node:
   ```bash
   numactl --cpunodebind=0 --membind=0 ./build/md_runtime --config cpp/config/venue_equities.conf
   ```
3. Configure `partition.<id>.cpu` and `partition.<id>.numa_node` (or `base_core` and `numa_node`) in the `.conf` file. `validate_runtime_safety()` enforces core bounds and NUMA alignment before any real-time thread starts.

---

## 7. Failure Modes, Diagnosis & Corrective Action

| Symptom | Diagnosis Steps | Corrective Action |
| :--- | :--- | :--- |
| **Socket bind failure** (`Failed to bind UDP feed socket`) | Check `stderr` for `errno` (`EADDRINUSE`, `EACCES`, `EADDRNOTAVAIL`). Run `lsof -iUDP:<port>` or `ss -ulnp \| grep <port>`. | Stop conflicting process or change `feed_port`/`feed_bind_ip`; for ports `< 1024`, grant `CAP_NET_BIND_SERVICE` or use `>= 1024`. |
| **No packets received** (`ingest_packets_received_total == 0`) | Verify `udp_feed=` in startup banner. Confirm multicast group (`--feed-mcast`) and routing (`ip maddr show` / `netstat -gn`). Test loopback with `nc -u`. | Correct `feed_bind_ip`, `feed_port`, or `feed_multicast_group`; verify firewall/IGMP join on NIC. |
| **Persistent gap / replay failure** (`unrecovered_gaps > 0`, `/readyz` `503`) | Check `stderr` for `[WARN] Replay requested` and `sequence_gaps_total` vs `ingest_os_drops_total`. Check NIC drops (`ethtool -S <iface>`). | Increase `feed_rcvbuf_bytes` (and OS `net.core.rmem_max`), verify replay TCP endpoint reachability, or fail over to Line B / standby. |
| **CPU assignment validation failure** (`exit 3`, `NonexistentCpuCore` or `OverlappingCpuAffinity`) | Inspect `host_cores=` in error/startup log; check `nproc` / `sysctl -n hw.ncpu`. | Set `base_core` / `partition.<id>.cpu` within `[0, host_cores - 1]` with distinct cores (or `--allow-overlapping-cores` in dev only). The runtime does not apply OS pinning. |
| **Config validation failure** (`exit 2` or `exit 3`, `UnknownConfigKey` / `DuplicateConfigKey`) | Read `[ERROR] Configuration parse failed` or `Startup safety validation failed` message for exact key/line. | Fix typo, remove duplicate non-`entitlement` key, or fix out-of-range rate limit / partition count (`2S+1F` in default binary). |
| **Contract mismatch** (`exit 3`, `ContractVersionMismatch`) | Compare `contract_version` in `.conf` against `./build/md_runtime --version`. | Update config `contract_version = 1.0` after verifying downstream consumers match contract `v1.0`, or deploy matching binary. |
| **Metrics port in use** (`Failed to bind HTTP metrics/health server`) | Check `lsof -iTCP:9100` or `ss -tlnp \| grep 9100`. | Stop stale `md_runtime` instance or pass `--metrics-port <free_port>`. |
| **Distribution ring saturation** (`/readyz` `503`, `max_dist_ring_fill_ratio >= 0.95`) | Check slow M2M/SHM consumer and `edge_backpressure_drops_total`. | Speed up consumer `poll_distribution()` loop or isolate consumer CPU; `/readyz` auto-recovers once fill `< 0.95`. |

---

## 8. Clean Restart & Rollback Procedure

1. **If the shutdown deadline is exceeded, the process exits with code 6 and queued, unflushed data can be lost.** The watchdog logs this warning before exiting. An exact pending-record count is unavailable because an arbitrary blocked sink does not expose one. To request a normal graceful shutdown, send `SIGTERM`:
   ```bash
   runtime_pid="$(pgrep -n -x md_runtime)"
   kill -TERM "$runtime_pid"
   ```
   - `md_runtime` immediately logs `Shutdown signal (15) received; starting graceful_shutdown_drain...`
   - Calls `platform->graceful_shutdown_drain(...)` which transitions `lifecycle` to `Draining` (`/readyz` returns `503`), halts ingress, drains distribution/archive rings, and logs:
     `Graceful shutdown complete: rings_empty=true archival_flushed=... ...`. The bundled runtime rejects S3 uploads, so archival data causes a failed drain and process exit code `5` until a real transport is configured.
   - Sending a **second** `SIGTERM`/`SIGINT` forces immediate exit (`_Exit(128 + sig)`). Otherwise, `force_exit_timeout_ms` starts a process-level watchdog to bound the drain; it cannot guarantee completion or persistence of queued data.
2. **State Lost vs. State Recovered on Restart**:
   - **Lost (ephemeral in-memory)**: Current LVC top-of-book snapshot, per-partition ring buffers, and hot-symbol classification counters.
   - **Preserved**: Static config and entitlements in `.conf`. Remote S3 behavior and production exchange replay still require deployment credentials and venue qualification; local integration paths do not certify either service.
3. **Start the new/rolled-back binary**:
   ```bash
   ./build/md_runtime --config cpp/config/venue_equities.conf
   ```
   Verify `/healthz` and `/readyz` return HTTP `200` before routing downstream consumers.

---

## 9. Deployment Readiness Checklist (Requires External Production Integrations)

1. Verify package checksums against `MANIFEST` (`shasum -a 256 -c MANIFEST` or `sha256sum -c MANIFEST`) and confirm `./bin/md_runtime --version` prints `md_runtime 1.0.0 (contract v1.0, wire v1)`.
2. Run a dry-run config check (`./bin/md_runtime --config <conf> --oneshot --metrics`) and confirm exit code `0`.
3. Start `md_runtime` with the production config (under `numactl` on Linux) and inspect the startup banner for `version`, `contract`, `partitions`, `pinning`, `http_endpoints`, and `udp_feed` (`rcvbuf_effective`).
4. Confirm `curl -fsS http://127.0.0.1:9100/healthz` returns HTTP `200` with `"live":true`.
5. Confirm `curl -fsS http://127.0.0.1:9100/readyz` returns HTTP `200` with `"ready":true`.
6. Confirm Prometheus is scraping `http://127.0.0.1:9100/metrics` and `md_platform_ingest_packets_received_total` is incrementing (when feed is active).
7. Watch `md_platform_sequence_gaps_total`, `md_platform_unrecovered_gaps`, `md_platform_ingest_parse_errors_total`, and `md_platform_ingest_os_drops_total` for the first 5 minutes; all error/drop gauges should remain `0`.
8. Confirm `md_platform_max_dist_ring_fill_ratio` and `md_platform_max_archive_ring_fill_ratio` remain `< 0.50` under steady-state market load.
9. With an externally supplied archival transport, confirm `md_platform_archive_upload_failures_total == 0` and S3 segments are landing in the configured prefix. The bundled runtime rejects these uploads.
10. Document the active PID, config hash, and baseline scrape URL in the shift handoff log.

---

## 10. Regression Suite & Capacity Planning

```bash
python3 cpp/tests/run_regression_suite.py
```
- **Correctness Gate**: The 21 `cpp/tests/test_*.cpp` programs and `md_runtime_main.cpp` must compile under `-std=c++20 -O3 -Wall -Wextra -Werror -Wshadow -Wconversion -Wpedantic` and exit `0`. The count is reported by `python3 cpp/tests/run_regression_suite.py` (`[PASS NN/21]` lines).
- **Performance Gate**: Compares `ns/msg` against [regression_baselines.json](../tests/regression_baselines.json) (`default_max_regression_pct: 35.0%`). Results are host-specific and should not be treated as service-level latency guarantees.

---

## 11. Release Packaging

```bash
python3 cpp/scripts/package_release.py --out-dir build/release
```

Generates `build/release/md_platform-1.0.0-contract-v1.0.tar.gz` containing `include/`, `bin/md_runtime`, `config/`, `docs/`, `INSTALL.md`, `MANIFEST`, and `MANIFEST.json`.
