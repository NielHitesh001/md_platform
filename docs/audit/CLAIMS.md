# Documentation claim audit

Audit date: 2026-12-06. Line references identify the checked-out final documentation. VERIFIED means checked against current code or a fresh local run; FALSE means the statement was contradicted; OVERSTATED means it implied stronger behavior/evidence than exists; UNVERIFIABLE means the required external or historical evidence is unavailable. Historical claims are evaluated as historical reports, not re-certified.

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
| C++ build, version, one-shot, 18-program regression, packaging commands (18–33) | Fresh final logs in `logs/final/`; regression reports all tests and benchmark gates passed | VERIFIED |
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
| Regression runner discovers 18 test programs and compiles runtime (8) | Runner source and fresh 18-program run | VERIFIED |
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
| Linux affinity guidance explicitly not applied; current runtime validates only (section 6) | Runtime source and startup banner | VERIFIED |
| Failure diagnoses and corrective action (section 7) | Config/parser/socket source; service-specific external checks are instructions, not tested here | VERIFIED where tied to code; environmental diagnosis recommendations UNVERIFIABLE |
| Shutdown drains and returns failure for unavailable archival writes; force timeout not wall-clock enforced (section 8) | Runtime source and TSan archival-failure integration; option parser vs shutdown code | VERIFIED |
| Readiness checklist requires external archival integration and deployment verification (section 9) | Current missing integration and code | VERIFIED as a checklist, not completed release qualification |
| 18 correctness programs and host-specific performance gate (section 10) | Fresh regression; baseline JSON and runner | VERIFIED; benchmark numbers are machine-specific |
| Release package contents (section 11) | Fresh package manifest inspection | VERIFIED |

## New audit/hardening documents

`CONTRIBUTING.md`, `SECURITY.md`, and the new `ADR_RACE_FREE_RECOVERY.md` state commands, reporting channels, and concurrency rationale. They were checked against workflow, code, and regression/sanitizer results. No claim is made that external sink integrations, live credentials, allocation counts, or production SLAs were validated.

