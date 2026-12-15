# Baseline and final verification

Audit date: 2026-12-06. Claims register: [CLAIMS.md](CLAIMS.md). Baseline was run in a detached worktree at original `5eb8261`. Follow-up verification includes commits `e0d7731`, `ea9d7ad`, `427d56c`, `f2ff499`, `5b3d86a`, `03118f6`, and `5d1ac8a`. Retained logs are under the repository-relative `docs/audit/logs/` path. Workstation and temporary local paths found in prior commits have been scrubbed from the current tree; see [HISTORY_EXPOSURE.md](HISTORY_EXPOSURE.md) for the immutable-history finding. New follow-up results were run interactively and were not saved as raw logs. PASS means completed successfully in the named environment; NOT RUN means no reliable evidence is available.

## Runtime readiness and shutdown behavior

The shipped runtime drains archive rings from its event loop and exports archive ring push failures. `/readyz` reflects lifecycle and feed connectivity; it does not fail solely because the recovery tracker has stale instruments. The runtime's replay client only logs replay requests, and TCP exchange replay is not implemented, so operators must use the stale count and replay telemetry to identify possible data gaps. The first observed venue sequence establishes the arbitrator baseline because no durable sequence checkpoint is available at startup.

SIGTERM completes with exit status 0 after the graceful drain attempt. If archival upload is unavailable or backpressured, the runtime logs the number of events remaining in its archive agent buffers; successful process shutdown does not mean those events were durably uploaded.

## Feed correctness follow-up

The feed owner holds sequence gaps inside a 64-packet reorder window for 100 μs of local feed time, then releases the oldest buffered packet and declares any remaining gap. The runtime polls the holdback timer every loop. MoldUDP64 session changes reset the sequence baseline and clear pending packets; jumps larger than one million sequences also resynchronize. When the pending window fills, it drains the oldest packet before handling the next packet; otherwise the first packet beyond the window can advance the sequence and strand all buffered packets as stale. The holdback accommodates the tested 40 μs paced reorder burst while limiting delay after a genuinely missing packet.

## Entitlement depth behavior

The distribution bus does not build L1 or L2 views from L3 order events. An L1-entitled subscriber therefore receives no `EquityL3` or `EquityL3Replace` events; those events are filtered rather than forwarding deeper data. Other supported event types continue through normal entitlement and asset-class checks. The regression `test_l1_subscriber_does_not_receive_l3_equity_events` verifies this behavior. L1/L2 projection remains a known limitation until a bounded view-construction layer is added.

Sequence gaps now create a venue-level stale range and replay request with instrument ID 0 because the missing message's instrument is unknown. A recovery sequence that does not cover the range is counted as rejected. Recovery updates are treated as book snapshots and replace the instrument's prior L2 state. ITCH Delete, attributed Add, execution-with-price, and Replace are decoded; Replace uses a distinct canonical message type carrying old and new order state. ITCH and LSE order tables reuse tombstones with bounded probing and expose overflow counts.

Hot-symbol migration copies the current envelope and book to the target fast lane before routing the triggering event, then completes the route handoff. The conflator ignores an older venue sequence after a newer event. This preserves the book snapshot across the synchronous feed-owner handoff; it does not impose a total order on consumers reading separate partition rings.

## Archive integrity follow-up

S3 object paths include a generated run ID and a sink-wide object sequence. Retries within one upload reuse the same key, while repeated local segment IDs from separate partitions or restarts receive distinct keys. The runtime config requires a byte-rate burst large enough for its 64-envelope maximum segment. Archive agents also flush a partial segment after one second of age. The hot-store tee and regulatory audit wrapper now update local state only after the downstream sink confirms success, avoiding duplicate records when the upload is retried.

## Point-in-time data follow-up

FRED observations request `output_type=4` (initial release only) and use the returned `realtime_start` vintage date. FRED provides a date rather than an intraday publication timestamp for this response, so the adapter conservatively assigns 23:59:59 UTC on that date; rows with no vintage date are skipped and logged instead of being assigned the observation date or a guessed release schedule. This is a date-level PIT guarantee, not an exact release-time guarantee. See the [FRED observations API documentation](https://fred.stlouisfed.org/docs/api/fred/series_observations.html).

Historical CSV and Tiingo bars now carry an exchange-calendar `session_close` timestamp and default `ingested_at` to that close. `as_of(ts)` requires both timestamps when `session_close` is present, preventing a same-day bar from appearing before the venue closes. Existing rows without the nullable field retain the prior date/ingestion-time behavior. Price quality checks reject non-finite OHLCV values. Split-derived prices use `split_adj_*` names and split factors must be finite and positive, preserving any vendor-provided `adj_close`. Upserts still keep the last duplicate row, but now atomically record each dropped duplicate key and count in `quality_log`.

## Clock and latency telemetry follow-up

Live UDP receive stamps now use the local `steady_clock` nanosecond domain instead of a synthetic incrementing counter, and distribution latency samples use a timestamp taken after ingestion. The runtime records only end-to-end local receive-to-distribution latency: intermediate per-event hop timestamps are not propagated and exchange timestamps are not assumed to share the local monotonic clock. The RTS 25 audit hook remains explicitly proof-of-concept and non-compliance-grade; without a verified PTP mapping, its clock drift fields are diagnostic placeholders and cannot establish regulatory clock compliance.

## Hardening follow-up

Hot archive tick slots use atomic payload words under a sequence lock, and LVC snapshot reads return owned values with distinct found/not-found/contended results and bounded backoff. Entitlement table readers pin their selected epoch while the single control-plane writer waits before reusing that table; subscribers are reauthorized and filtered by venue and asset class on each publish, and revoked or narrowed rules evict them on the next event. Health degradation reports new overload/failure counts since the last health sample, plus persistent saturation and capacity failures. Recovery table overflow and LVC insert failures remain exported; either makes health degraded.

The HTTP endpoint accepts GET only, ignores query strings when matching paths, returns an error on truncated metrics, and uses a 100 ms client timeout to bound serial-server starvation. Runtime shutdown watchdog and HTTP threads start before main-thread affinity is applied. UDP unicast no longer sets `SO_REUSEADDR`; an optional `feed_allowed_source_ip` config filters senders, and MoldUDP64 heartbeats flag unseen tail sequence ranges for replay. The built-in runtime config uses the non-production `transport-disabled` bucket name so one-shot startup checks can run; the bundled runtime still has no S3 transport, and deployments must set `s3_bucket` explicitly. `force_exit_timeout_ms` rejects 0 and values above `INT64_MAX`, and fixed-size config copies reject truncation. Parquet cache replacement is atomic, Tiingo tickers are URL-encoded, and pagination has a configurable page cap (default 1,000).

## Toolchain

| Item | Baseline/final environment |
|---|---|
| Local follow-up OS / architecture | macOS Darwin 27.2, arm64 |
| Local follow-up compiler | Apple clang 21.0.0 (`c++`) |
| C++ standard | C++20 compile probe and project strict builds passed |
| Python host | 3.15.2; project environment selected Python 3.12.0 via uv |
| uv | 0.11.7 |
| ShellCheck | 0.12.0 |
| clang-tidy | NOT RUN locally: binary unavailable. CI job uses `clang-tidy-18`; hosted result pending. |

## Platform Matrix

| Platform | Build / regression / sanitizer coverage | Evidence status |
|---|---|---|
| macOS 15 (CI) | strict C++ build and regression suite; local host additionally ran strict build, regression, ASan, UBSan, and TSan | Local checks PASS; hosted macOS job has not run in this audit. |
| Ubuntu 24.04 (CI) | pinned `g++-13` strict build, regression suite, ASan, UBSan, TSan, Linux affinity mask test, and `clang-tidy-18` job | On Linux, requested affinity applies only to the single runtime thread; macOS is validation-only, and no performance effect has been measured. Hosted run pending, so Linux execution is NOT YET VERIFIED. |

The workflow triggers on both `push` and `pull_request`. This report has no hosted run URL or checked-in hosted log, so it does not mark any GitHub-hosted job as passed.

## Commands and outcomes

| Check | Baseline | Final | Evidence / notes |
|---|---|---|---|
| `uv sync --python 3.12 --extra dev` | PASS | PASS | `uv_sync.log`; final clean resolution/check |
| README strict C++ single-file build (`c++ -std=c++20 -O3 -Wall -Wextra -Werror ... md_runtime_main.cpp`) | PASS | PASS | Single-file command links successfully; final also adds `-Wshadow -Wconversion -Wpedantic` |
| `./build/md_runtime --version` | PASS | PASS | version is `1.0.0`, contract `v1.0`, wire `v1` |
| `./build/md_runtime --oneshot --metrics` | NOT RUN | PASS | starts HTTP and exits; no feed packets required |
| `python3 cpp/tests/run_regression_suite.py` | PASS (18 at baseline) | PASS (21 current + real-runtime integration) | Five follow-up gate runs worst-case deltas: min +29.76%, median +31.92%, max +32.49%, within the +35% gate. See [FINDING_EVIDENCE.md](FINDING_EVIDENCE.md). |
| `test_hotpath_allocations.cpp` | NOT PRESENT | PASS locally (macOS counter) | Current regression suite includes 1,000 steady-state iterations on each of two partitions. macOS counts global C++ allocation operators; Linux adds `malloc`/`calloc`/`realloc`/`free` linker wrappers, but that instrumentation awaits Linux CI. |
| `test_os_affinity.cpp` | NOT PRESENT | PARTIALLY VERIFIED | Compiles on macOS, whose validation-only branch does not assert OS affinity. Linux test pins a worker, performs work, then reads back the mask inside that thread; hosted execution pending. |
| `test_shutdown_deadline.cpp` | NOT PRESENT | PASS | Child process blocks indefinitely; test asserts exit code 6, the queued/unflushed-data-loss warning, and 100 ms–2 s elapsed time. |
| `python3 cpp/scripts/package_release.py` | PASS | PASS | final manifest includes 39 staged files; package output checked twice for deterministic hash |
| `uv run pytest -v` | PASS (21) | PASS (37 passed, 2 skipped) | Live Tiingo/FRED tests are skipped because credentials were not supplied. |
| `uv run ruff check .` | FAIL (5 E501) | PASS | all checks passed |
| `uv run marketdata init` | PASS | PASS | local DuckDB initialization |
| `uv run marketdata ingest --source csv --file tests/fixtures/prices_sample.csv` | PASS | PASS | local CSV path; no live API credentials involved |
| `uv run marketdata validate` | PASS | PASS | final reports zero issues for fixture data |
| `python3 cpp/tests/run_sanitizers.py address` | NOT RUN | PASS | Separate ASan build for all 21 programs and runtime compilation. |
| `python3 cpp/tests/run_sanitizers.py undefined` | NOT RUN | PASS | Separate UBSan build for all 21 programs and runtime compilation. |
| `python3 cpp/tests/run_sanitizers.py thread` | FAIL (8 races) | PASS locally | Local macOS TSan run passed all 21 programs and runtime integration. Linux hosted execution remains unverified. |
| ShellCheck all fenced Markdown Bash blocks | FAIL (1 invalid `kill -TERM <pid>` example) | PASS | final helper passed all fenced Bash blocks |
| ShellCheck `.sh` files | PASS (none found) | PASS (none found) | inventory contains no shell script files; Python helper invokes ShellCheck for Markdown blocks |
| Relative Markdown links | PASS | PASS | checked referenced relative paths exist |
| clang-tidy | NOT RUN | NOT RUN locally | Binary unavailable on this host; `.clang-tidy` and Linux CI job added. No hosted result is claimed. |
| Live Tiingo/FRED requests | NOT RUN | NOT RUN | No provider credentials/service qualification performed; integration tests were skipped. |

## Scope and limitations

- Historical `validation/DRILL_REPORT.md` PASS entries remain reports of a previous operator. The original package/process is absent, so current independent status for those exact drill steps is UNVERIFIABLE.
- The TSan runtime integration deliberately exercises unavailable archival writes: runtime exits 0 after reporting buffered unflushed events. A successful production S3 drain is not claimed.
- Replay over TCP, actual S3 persistence, live provider behavior, and per-partition runtime worker threads remain unimplemented or unverified. Linux affinity code is implemented and has a mask-verification test, but awaits Linux CI execution. macOS remains validation-only.
- Allocation counting now passes for warmed SPSC push/pop, envelope construction, and partition fan-out. This does not cover every adapter, recovery, runtime, or library path; broader zero-allocation behavior is unverified.
- The local macOS allocation test counts global C++ allocation operators only. The Linux build adds GNU ld wrappers for `malloc`, `calloc`, `realloc`, and `free`; that Linux instrumentation is configured for CI and awaits hosted execution.
- `force_exit_timeout_ms` is enforced with a process-level watchdog. A blocked shutdown exits abruptly with code 6; this does not guarantee persistence of queued data.
- FRED vintage dates have date-level, conservative end-of-day precision; exact intraday publication times are not supplied by the selected response format.
- Health degradation is an interval signal over increases since the last health sample; cumulative counters remain available separately for diagnosis.
- Lower-depth entitlement authorization is rechecked, but the distribution bus does not currently construct L1/L2 views from L3 messages; consumers need a feed matching their authorized depth. Replay is still a logging client, and the production S3 transport remains unavailable in this binary.
- No dependency was added. `pyproject.toml` remains aligned to the existing C++ platform release version `1.0.0`.

## Audit finding commits

Phase commits group the related findings, with identifiers in each commit message:

| Findings | Commit |
|---|---|
| F1–F3 | `d296a08` |
| F4–F9 | `9a7078b` |
| F10–F12 | `a05bfcf` |
| F13–F15 | `e254e7d` |
| F16–F19 | `7a92196` |
| F20 | `4c79b39` |
| Phase 7 hardening list | `b08b439` |

