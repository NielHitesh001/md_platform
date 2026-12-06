# Documentation claim audit

Audit date: 2026-12-06. Line references identify the checked-out documentation at the original audit pass. The follow-up evidence section supersedes earlier status entries where they differ. VERIFIED means checked against current code or a fresh local run; FALSE means the statement was contradicted; OVERSTATED means it implied stronger behavior/evidence than exists; UNVERIFIABLE means the required external or historical evidence is unavailable. Historical claims are evaluated as historical reports, not re-certified.

## README.md

| Quoted claim (file:line) | Evidence checked | Verdict |
|---|---|---|
| “md_runtime v1.0.0, Contract v1.0, Wire v1” (3) | `cpp/include/platform_version.hpp`, fresh `--version`, package manifest | VERIFIED |
| “Header-only adapters” for ITCH, MDP, OPRA, MITCH and MoldUDP64 (10) | Named headers exist; regression programs compile and exercise adapters | VERIFIED |
| “Lock-free SPSC rings” and 128B `CanonicalEnvelope` (11) | `marketdata_hotpath.hpp` definitions and strict C++ regression compile; header size static assertions | VERIFIED |
| “runtime currently has no per-partition worker threads”; allocation behavior needs counter verification (11, 13) | `md_runtime_main.cpp`; no allocation-counter test exists | VERIFIED / UNVERIFIABLE (zero-allocation guarantee) |
| Recovery marks stale and requests replay (12) | `recovery_engine.hpp`; tests exercise sequence gap and recovery mailbox | VERIFIED for state transitions; runtime replay transport is logging-only (14) |
| Runtime has config validation, health endpoints, signal drain; does not pin per-partition threads (13) | Runtime source; one-shot and TSan UDP/HTTP/drain integration | VERIFIED, with drain timeout limitations documented in deployment guide |
| Shared-memory IPC, conflation, entitlements and S3 sink interface; bundled archival transport rejects uploads and replay only logs (14) | Named headers and `UnavailableS3Transport` / logging replay implementation | VERIFIED |
| C++ build, version, one-shot, 21-program regression, packaging commands (18–33) | Current command `python3 cpp/tests/run_regression_suite.py` reports `[PASS NN/21]` | VERIFIED |
| Foreground service remains running until signal (35–39) | Runtime signal loop; graceful signal behavior exercised under TSan | VERIFIED |
| Python store is “point-in-time-safe” (51, 94–103) | Edge tests cover as-of restatements, date boundaries, splits, idempotence. FRED fallback remains explicitly heuristic and unverified against provider vintages (100) | OVERSTATED as an absolute guarantee; conservative implementation behavior VERIFIED, provider-level guarantee UNVERIFIABLE |
| Polars strict types/schema and Arrow interoperability rationale (55) | Dependency and code paths checked; no comparative benchmark in repository | OVERSTATED as performance assertion; descriptive implementation choice |
| API keys via environment; HTTP failure omits URLs (63–68) | `MarketDataConfig` SecretStr usage and adapter exception-redaction test | VERIFIED |
| CLI commands init, CSV/Tiingo/FRED ingest and validate (72–83) | CLI parser and fresh local init/CSV/validate; live providers require credentials and were not run | VERIFIED for local commands; live Tiingo/FRED UNVERIFIABLE |
| PIT query rules, timestamp fields and FRED 13:30/23:59:59 fallback (94–100) | DDL/query implementation and new tests. FRED actual vintage timing not checked against service data | VERIFIED as implemented, provider correctness UNVERIFIABLE |
| Split adjustment and dividend handling (101) | New edge test compounds split factors and confirms dividends are ignored | VERIFIED |
| Invalid rows logged and idempotent transactional upserts (102–103) | Store/loader implementation and tests; re-ingest idempotence test | VERIFIED |
| CSV columns and additional table support (105–113) | Adapter schema mapping and CLI implementation | VERIFIED |
| Adapter authoring rules (117–121), including no direct DB/Parquet writes and SecretStr (119–120) | Grep/review of adapters and loader; secrets remain config SecretStr | VERIFIED |

## CHANGELOG.md

| Quoted claim (file:line) | Evidence checked | Verdict |
|---|---|---|
| Unreleased bullets describe retry/redaction, recovery/LVC fixes, version alignment and tests/CI (5–13) | Source diff, fresh pytest/Ruff/regression/sanitizer/CI configuration | VERIFIED |
| Historical v1.0.0 feature bullets describe live ingestion hardening and CLI/config behavior (17–26) | Headers, tests and runtime parser/source | VERIFIED for present behavior; historical release-time attribution itself is not independently recoverable |
| Runbook and runtime exclude S3/replay/OS affinity integrations (27–28) | Runtime classes and deployment docs | VERIFIED |
| Tarball file list and compatibility statement (29–33) | Fresh package output/manifest; canonical layouts and version headers unchanged | VERIFIED for contents and compatibility; archive hash reproducibility checked by comparing two local builds |

## IMPLEMENTATION_REPORT.md

| Quoted claim (file:line) | Evidence checked | Verdict |
|---|---|---|
| C++ components and Python storage components are present (7–9) | Repository inventory and named implementations | VERIFIED |
| Regression runner discovered 18 test programs at the original audit pass (8) | Historical run; current `python3 cpp/tests/run_regression_suite.py` discovers and passes 21 programs | VERIFIED historically; CURRENT COUNT 21 |
| Runtime rejects archive upload; replay client only logs; simulated harness is not live TCP recovery (10–11) | Runtime implementation and integration test | VERIFIED |
| Old validation logs record 18/18 and simulated integration (15–16) | Retained historical logs | VERIFIED as what logs state, not independently validated as current |
| Old drill cannot be independently reproduced; no allocation-counter evidence (17–18) | Artifact/process absent; no allocation counter in tree | VERIFIED |
| Production work remains for real persistence/replay and service validation (20–22) | Missing implementations and no external credentials/endpoints | VERIFIED |

## TODO.md

| Quoted claim (file:line) | Evidence checked | Verdict |
|---|---|---|
| Dividend total-return mode, EDGAR adapter, Parquet compaction, close timestamp alignment and security master are future work (3–7) | Current implementation/schema inventory | VERIFIED as unimplemented scope |
| Real S3, exchange replay, OS affinity, FRED vintage validation, allocation counting remain (8–9) | Current runtime, provider tests and absence of allocation instrumentation | VERIFIED |

## validation/DRILL_REPORT.md

| Quoted claim (file:line) | Evidence checked | Verdict |
|---|---|---|
| Previous operator reported successful extraction, checksums, startup, endpoints, UDP gap and signal-drain observations (3–22) | Original artifact/process absent. Current code contradicts archival success when archive data is present; new runtime TSan integration confirms exit 5 and `archival_flushed=false` | UNVERIFIABLE as historical report; old archival success would be FALSE for current bundled transport |
| Historical drill says replay logged and no real TCP replay; Linux-only notes (26–27) | Runtime and platform conditionals | VERIFIED |
| Historical PASS, current independent UNVERIFIABLE (29–31) | No original package/process retained | VERIFIED |

## cpp/docs/ADR_HOTPATH_INVARIANTS.md

| Quoted claim (file:line) | Evidence checked | Verdict |
|---|---|---|
| Scope excludes complete parallel runtime; routing/migration and spillover rules (3–11) | Header implementation and regression suites; runtime thread model | VERIFIED, with horizontal scaling explicitly a design capability only |
| Dual ring fan-out/conflation, fixed capacity and queue-pressure counters (13 onward) | Partition/fanout code and tests; saturation metrics | VERIFIED as implemented |
| Claims on zero allocation/performance (where discussed) | No allocation counter; benchmark is host-specific | UNVERIFIABLE; docs now say design goal and avoid SLA language |

## cpp/docs/ADR_MILESTONE_A_RUNTIME.md

| Quoted claim (file:line) | Evidence checked | Verdict |
|---|---|---|
| Runtime starts UDP feed/HTTP server, exposes health and metrics, validates config, handles drain (document sections) | `md_runtime_main.cpp`; one-shot and TSan UDP/HTTP/signal integration | VERIFIED with explicit archive and timeout caveats |
| Runtime uses logging replay client, unavailable S3 transport, CPU assignment is not OS affinity (document sections) | Runtime construction and transport classes | VERIFIED |
| Historical milestone claims/results (historical sections) | Retained logs only; no original artifact | UNVERIFIABLE as current qualification |

## cpp/docs/INTERFACE_CONTRACTS.md

| Quoted claim (file:line) | Evidence checked | Verdict |
|---|---|---|
| Allocation is a design goal with no counter test (9) | No allocation instrumentation in tests | VERIFIED |
| Single writer, sequence-preserving migration and queue/cache behavior (10–12) | Implementation and C++ regression | VERIFIED |
| Strict compiler warning baseline (13) | Fresh strict regression/build | VERIFIED |
| Canonical header is 48 bytes and envelope is cache aligned with inline payload (19–24) | Header definitions/static assertions | VERIFIED |
| Frozen interfaces, replay callback mailbox, rejecting runtime sink, unmeasured allocation (28–38) | Header implementations and runtime wiring | VERIFIED, except pinning-policy interface is a policy/helper and is not applied by runtime |
| Recovery/LVC concurrency ADR preserves layout/wire version and versioning policy (42–53) | New ADR plus platform version/header layout and diff | VERIFIED; public ABI/wire layout unchanged |

## cpp/docs/DEPLOYMENT_RUNTIME.md

| Quoted claim (file:line/section) | Evidence checked | Verdict |
|---|---|---|
| Build/startup/config/replay-file/health/metrics examples (sections 1–4) | Fresh build, version, one-shot; parser/server source. Long-running endpoint examples require an operator-started process | VERIFIED as commands/expected behavior, with separate process requirement |
| Health and readiness conditions, metric names and meanings (sections 4–5) | `runtime_http_server.hpp`, exporter, pipeline counters | VERIFIED for implementation; recommended alert thresholds are operational suggestions, not measured SLAs |
| On Linux, requested affinity applies only to the single runtime thread; macOS is validation-only, and no performance effect has been measured (section 6) | Runtime source and worker-thread mask test; hosted Linux job pending | PARTIALLY VERIFIED |
| Failure diagnoses and corrective action (section 7) | Config/parser/socket source; service-specific external checks are instructions, not tested here | VERIFIED where tied to code; environmental diagnosis recommendations UNVERIFIABLE |
| Shutdown drains and returns failure for unavailable archival writes; force timeout not wall-clock enforced (section 8) | Runtime source and TSan archival-failure integration; option parser vs shutdown code | VERIFIED |
| Readiness checklist requires external archival integration and deployment verification (section 9) | Current missing integration and code | VERIFIED as a checklist, not completed release qualification |
| 21 correctness programs and host-specific performance gate (section 10) | `python3 cpp/tests/run_regression_suite.py`, current runner output and baseline JSON | VERIFIED; benchmark numbers are machine-specific |
| Release package contents (section 11) | Fresh package manifest inspection | VERIFIED |

## New audit/hardening documents

`CONTRIBUTING.md`, `SECURITY.md`, and the new `ADR_RACE_FREE_RECOVERY.md` state commands, reporting channels, and concurrency rationale. They were checked against workflow, code, and regression/sanitizer results. No claim is made that external sink integrations, live credentials, allocation counts, or production SLAs were validated.

## Follow-up pass evidence (2026-12-06)

| Open item | Updated verdict | Evidence and commit |
|---|---|---|
| A1 README point-in-time wording | RESOLVED as a documentation claim | README now limits coverage to tested as-of/restatement, date-boundary, split, and idempotence cases and explicitly excludes provider-level correctness. `uv run pytest -v` (27 passed, 2 credential-gated skips). Commit `e0d7731`. FRED vintage correctness remains UNVERIFIABLE. |
| A2 Polars performance rationale | RESOLVED | Removed “minimal overhead”; rationale now describes types, alignment, and Arrow interoperability only. Commit `e0d7731`. |
| A3 zero-allocation wording and measurement | PARTIALLY RESOLVED | `test_hotpath_allocations.cpp` measures 1,000 steady-state iterations on two routed partitions. It counts global `new`/`new[]` on both OSes; Linux regression/sanitizer builds additionally wrap `malloc`, `calloc`, `realloc`, and `free` using GNU ld. macOS run only covers C++ allocation operators. Latest local command `python3 cpp/tests/run_regression_suite.py` passed; latest ASan/UBSan/TSan runs passed on macOS. Claim is limited to those paths and that platform-specific counter. Commits `f2ff499`, `5d1ac8a`; hosted Linux allocator-hook run pending. |
| A4 historical drill report | RESOLVED | Prominent historical/non-qualification banner added; historical observations were not edited. `validation/CURRENT_DRILL.md` provides current steps and expected archival failure. Commit `e0d7731`. |
| A5 historical implementation and milestone reports | RESOLVED | Both clearly identify historical status and disclaim current qualification. Commit `e0d7731`. |
| B1 shutdown deadline | RESOLVED for bounded process termination | `ShutdownDeadline` watchdog logs that queued/unflushed data may be lost, then calls `_Exit(6)` when shutdown remains blocked. `test_shutdown_deadline.cpp` blocks indefinitely in a child and asserts exit code 6, the loss warning, and a 100 ms–2 s tolerance. Passed in regression, ASan, UBSan, and TSan. Exact pending-record count is unavailable because an arbitrary blocked sink exposes no such count. Commit `f2ff499`. |
| B2 allocation counter | PARTIALLY RESOLVED | Result wording is “zero allocations observed in these paths under this counter.” The Linux C allocator wrappers are configured but were not exercised on this macOS host. No whole-library result is claimed. Test: `test_hotpath_allocations.cpp`; `python3 cpp/tests/run_regression_suite.py`. |
| B3 CPU affinity | PARTIALLY RESOLVED | On Linux, requested affinity applies only to the single runtime thread; macOS is validation-only, and no performance effect has been measured. `test_os_affinity.cpp` verifies the read-back mask from inside the pinned worker on Linux. Local macOS test compiles but its Linux assertion branch is skipped; Linux CI job is configured but hosted execution is pending. Commits `f2ff499`, `5b3d86a`. |
| B4 per-partition worker threads | RESOLVED as a limitation disclosure; NOT IMPLEMENTED | README, deployment guide, ADRs, and TODO state plainly that feed events run on one main thread. No workers were added. Commits `e0d7731`, `ea9d7ad`. |
| B5 replay over TCP | RESOLVED as a limitation disclosure; NOT IMPLEMENTED | Startup banner prints `tcp_exchange_replay=not-live`; TSan runtime integration asserts this string. `python3 cpp/tests/run_sanitizers.py thread` passed. Commit `ea9d7ad`. |
| B6 S3 transport | RESOLVED as a limitation disclosure; NOT IMPLEMENTED | No dependency added. Runtime TSan integration queues data, asserts exit code 5 and `archival_flushed=false`. Real S3 persistence is UNVERIFIABLE until a transport and credentials are supplied. Commit `ea9d7ad`. |
| B7 Linux-only paths | PARTIALLY RESOLVED | Linux affinity code and test added; Linux strict build/regression/sanitizer jobs use Ubuntu 24.04 and pinned `g++-13` in CI. No hosted CI execution was available in this work session, so Linux compilation/execution is NOT YET VERIFIED. Commit `ea9d7ad`; workflow `427d56c`. |
| C1 clang-tidy | PARTIALLY RESOLVED | `.clang-tidy` and a `clang-tidy-18` CI job were added. Local `command -v clang-tidy` returned no binary; hosted CI result pending. It is NOT RUN locally and is not claimed as passing. Commit `427d56c`. |
| C2 platform matrix | PARTIALLY RESOLVED | Linux GCC 13 build/regression/ASan/UBSan/TSan and macOS 15 build/regression jobs are configured. Local macOS strict build, regression, ASan, UBSan, and TSan passed. Hosted Linux/macOS jobs have not run during this pass. Commands: `c++ -std=c++20 -O3 -Wall -Wextra -Werror -Wshadow -Wconversion -Wpedantic -Icpp/include cpp/src/md_runtime_main.cpp -o build/md_runtime`; `python3 cpp/tests/run_regression_suite.py`; `python3 cpp/tests/run_sanitizers.py address`; `python3 cpp/tests/run_sanitizers.py undefined`; `python3 cpp/tests/run_sanitizers.py thread`. Commits `ea9d7ad`, `427d56c`. |
| C3 live providers | RESOLVED as opt-in test coverage; LIVE BEHAVIOR UNVERIFIABLE | `tests/test_live_providers.py` requires the respective environment key and is marked integration. `uv run pytest -v` reported 27 passed and 2 skipped because keys were absent. How to opt in is in README. No fake keys or live calls were used. Commit `427d56c`. |
| C4 checked-in logs | PARTIALLY RESOLVED | The committed `docs/audit/logs/` files include historical local paths in commits `a906779`, `cb85ee9`, and `bd3382d`; the current tracked copies use relative paths and `.gitignore` now ignores `logs/`. See `HISTORY_EXPOSURE.md`; no history rewrite has been performed. Current-tree grep found no username, workstation-folder, or local absolute path matches. Commit `03118f6`. |
| C5 TSan | PARTIALLY RESOLVED | `python3 cpp/tests/run_sanitizers.py thread` passed locally on macOS, including runtime integration and all 21 programs. Linux TSan is configured but hosted execution is pending; no hosted run URL/log is available. Commits `ea9d7ad`, `427d56c`. |

## Known limitations at release

## Review follow-up (2026-12-06)

| Item | Status | Evidence and commit |
|---|---|---|
| 1. Status labels and regression count | RESOLVED | `python3 cpp/tests/run_regression_suite.py` passed 21 programs. README, runbook, and this report say 21 and show that command. TSan is PARTIALLY RESOLVED pending Linux CI. Commit `03118f6`. |
| 2. Current-tree local path scan | RESOLVED | Tracked-file and `docs/audit/` scans for the username, workstation folder, and local absolute-path forms returned no matches after scrubbing. Commits `03118f6`, `5b3d86a`. |
| 3. Committed logs and ignore rules | PARTIALLY RESOLVED | `git log --all --oneline -- logs/` had no output; the required root-log path-content grep had no matches. Nested log history identified `a906779`; additional committed local-path examples are `cb85ee9` and `bd3382d`. `git check-ignore --no-index -v logs/future.log docs/audit/logs/future.log build/future` confirmed ignore rules. Current paths are scrubbed; shared history rewrite awaits maintainer decision. Commit `03118f6`. |
| 4. Allocation evidence | PARTIALLY RESOLVED | `test_hotpath_allocations.cpp` exercises two routed partitions and both ring edges. `python3 cpp/tests/run_regression_suite.py` passed locally on macOS using global C++ allocation operators. Linux GNU ld wrappers count C allocation calls but were not run on this host. Wording is limited to “zero allocations observed in these paths under this counter.” Commit `f2ff499`. |
| 5. Affinity evidence | PARTIALLY RESOLVED | Linux test pins a worker, performs work, and reads its mask from that worker. Linux execution awaits hosted CI. Documentation says affinity is only on the single runtime thread, macOS is validation-only, and performance effect is unmeasured. Commits `f2ff499`, `5b3d86a`. |
| 6. Shutdown deadline reporting | RESOLVED | Deadline warning precedes `_Exit(6)`; child-process test asserts the warning, exit code, and timing. Exact queued-record count is unavailable because an arbitrary blocked sink has no pending-count interface. Regression and ASan/UBSan/TSan all passed locally. Commit `f2ff499`. |
| 7. Hosted CI configuration | PARTIALLY RESOLVED | Workflow has `push` and `pull_request` triggers and Linux, macOS, and clang-tidy jobs. No hosted run URL/log is available; no hosted job is marked passed. Commit `5b3d86a`. |

## Known limitations at release

- **Real S3 persistence: UNVERIFIABLE / NOT IMPLEMENTED.** Bundled transport rejects uploads; queued archival data makes runtime shutdown fail with code 5.
- **TCP exchange replay: NOT IMPLEMENTED.** The runtime replay client logs requests; only local recorded-file ingestion is available.
- **Per-partition worker threads: NOT IMPLEMENTED.** The runtime processes feed events on one main thread.
- **Live provider behavior: UNVERIFIABLE.** Tiingo/FRED integration tests were skipped without credentials; mocked tests do not qualify provider behavior.
- **Allocation sites outside measured paths: UNVERIFIABLE.** Counter coverage is limited to warmed ring push/pop, envelope creation, and partition fan-out.
- **macOS C allocator calls in the allocation test: NOT COUNTED.** macOS uses the global C++ allocation operators only; Linux linker wrappers additionally count `malloc`, `calloc`, `realloc`, and `free`, pending hosted Linux execution.
- **FRED vintage correctness: UNVERIFIABLE.** Release timestamps include heuristic fallbacks not compared against provider vintage data.
- **clang-tidy status: NOT RUN locally.** Configuration and CI job exist; hosted result is pending.
- **Historical drill report: NOT CURRENT QUALIFICATION.** Its reported `archival_flushed=true` conflicts with the current rejecting transport; see its banner and `validation/CURRENT_DRILL.md`.
- **Linux execution: PENDING CI.** Linux-specific affinity implementation and tests are configured in CI; this audit ran on macOS only.
- **Git history path exposure: DECISION REQUIRED.** Commit `a906779` added a workstation path to `docs/audit/logs/final/python_pytest.log`. The current copy is scrubbed. See [HISTORY_EXPOSURE.md](HISTORY_EXPOSURE.md); history remains unchanged pending maintainer approval.

