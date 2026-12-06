# Historical Milestone A Deployment Drill Report

> **HISTORICAL REPORT — NOT CURRENT QUALIFICATION.** This records a previous operator's observations. Its reported archival success (`archival_flushed=true`) does not hold for the current bundled transport, which rejects uploads. Do not use this report as evidence of current archival behavior or release qualification. See [CURRENT_DRILL.md](CURRENT_DRILL.md) for the current procedure and expected archival failure.

The following records the previous operator's reported results. The extracted artifact and process are no longer retained, so this audit cannot independently verify these steps. Do not treat this historical report as current release qualification.

- **Date (UTC)**: `2026-12-06T10:01:02Z` – `2026-12-06T10:01:03Z`
- **Release Artifact**: `build/release/md_platform-1.0.0-contract-v1.0.tar.gz`
- **Drill Directory**: `./md_drill_20261206T100102Z` (relative to the operator's working directory; clean extraction outside the build tree)
- **Host Environment**: macOS (ARM64, 10 cores)

## Drill Steps & Observed Results

| Step | Action / Command | Observed Output | Status |
| :--- | :--- | :--- | :--- |
| 1 | `tar -xzf .../md_platform-1.0.0-contract-v1.0.tar.gz -C ./md_drill_20261206T100102Z` | `rc=0`, extracted `md_platform-1.0.0-contract-v1.0/` | PASS |
| 2 | `shasum -a 256 -c MANIFEST` | `rc=0`, all 35 staged files reported `OK` | PASS |
| 3 | `./bin/md_runtime --version` | `md_runtime 1.0.0 (contract v1.0, wire v1)` | PASS |
| 4 | `./bin/md_runtime --config config/venue_equities.conf --feed-bind 127.0.0.1 --feed-port 15100` | Started `pid=72256`, HTTP on `127.0.0.1:9100`, UDP on `127.0.0.1:15100` (`rcvbuf_effective=262144`) | PASS |
| 5 | `curl -fsS http://127.0.0.1:9100/healthz` | HTTP `200`, `{"status":"ok","lifecycle":"ready","live":true,"ready":true,...}` | PASS |
| 6 | `curl -fsS http://127.0.0.1:9100/readyz` | HTTP `200`, `{"status":"ok","lifecycle":"ready","live":true,"ready":true,...}` | PASS |
| 7 | `curl -fsS http://127.0.0.1:9100/metrics` | HTTP `200`, 33 Prometheus series exported | PASS |
| 8 | Inject 4 MoldUDP64+ITCH packets (`seq=1,2,4,5`, dropping `seq=3`) over UDP `127.0.0.1:15100` | `ingest_packets_received_total=4`, `sequence_gaps_total=1`, `unrecovered_gaps=1`, `[WARN] Replay requested: venue=1 instrument=1 from_seq=3 to_seq=3`, `/readyz` flipped to HTTP `503` | PASS |
| 9 | `kill -TERM 72256` (`SIGTERM`) | `rc=0`, `Shutdown signal (15) received; starting graceful_shutdown_drain...`, `Graceful shutdown complete: rings_empty=true archival_flushed=true packets_received=4 parse_errors=0` | PASS |

## Deviations & Environment Notes

- In the standalone `md_runtime` drill, `LoggingReplayClient` logs the replay request (`from_seq=3 to_seq=3`) and `/readyz` flips to `503` (`unrecovered_gaps=1`). Full closed-loop UDP gap detection → TCP replay → `on_recovery_reconciled()` → stale cleared is verified in `validation/live_ingest_20261206T100032Z.txt` (`1000` total packets, `18` simulated drops, `12` replay requests handled in `11907 us`).
- `numactl` and `SO_RXQ_OVFL` are Linux-specific and unavailable on macOS (`nic_numa=-1`, `os_drop_supported=false`).

## Conclusion

**Historical reported status: PASS. Current independent status: UNVERIFIABLE.** Re-run the drill from a newly built artifact before using it as a release gate.
