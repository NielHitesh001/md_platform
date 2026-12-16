# Market Data Collection Engine — Current Handoff

## Follow-up Update (2026-12-16)

Runtime processing now uses one bounded worker queue and pinned worker thread
per compiled partition. Queue saturation blocks feed ingress instead of dropping
the current event, and hot-symbol migration waits for both workers before moving
the book snapshot.

Live MoldUDP64 recovery is wired through runtime config. Feed and replay
datagrams are merged at the raw packet layer before ITCH decoding, preserving
decoder state and book sequence. The local UDP loopback recovery test recovered
all 1,000 sequences across 9 simulated drops; the worker migration regression
also passed locally. Runtime endpoint keys are replay_server_ip, replay_port,
and replay_session.

Hosted CI passed on commit `0e9e844`: Linux GCC 13 strict build, all C++
regressions including affinity and allocator coverage, ASan, UBSan, TSan,
clang-tidy, Python pytest, Ruff, ShellCheck, plus the macOS strict build and
C++ regressions. See [run 49702715112](https://github.com/NielHitesh001/md_platform/actions/runs/49702715112).
The live FRED check passed for CPIAUCSL observations from January through March
2024: all three `output_type=4` initial-release values matched `output_type=1`
responses at their respective vintage dates. The adapter explicitly requests
the full real-time range because FRED's default as-of-today period can fail on a
date without a vintage. FRED provides date-only vintage information, so
`_vintage_end_of_day` remains a conservative UTC boundary rather than an exact
publication instant. A private AWS S3 test bucket is now set up in Sydney, and
a 24-byte probe passed an AWS console upload/download round-trip. This confirms
console object access only; application SigV4 transport still needs short-lived
credentials or an authorized AWS execution environment. CloudShell creation is
pending account verification. A production Nasdaq session/re-request endpoint
and SEC_USER_AGENT are also still not configured.

The current work is on the pushed temporary branch
codex/pending-market-data-ci, based on a checkout that is 11 commits behind
origin/main. No PR or history rewrite was created.

## Follow-up Update (2026-12-15)

The Python store now supports optional backward dividend adjustment, DuckDB
year-partitioned Parquet compaction with one output file per year, mapped SEC
company-facts ingestion using accession-specific filing-header timestamps,
SEC ticker/exchange/CIK resolution, and exchange-calendar `session_close`
timestamps for new CSV/Tiingo price rows.
The `as_of` query filters those new rows until both close and ingestion time.
Legacy rows keep a nullable close timestamp and the prior PIT behavior.

The current real-S3 transport was rechecked against Moto: all three tests in
`tests/test_s3_transport.py` passed, including signed PUT/HEAD/GET and runtime
archival. AWS console upload/download of a 24-byte probe also passed in the
dedicated private bucket. This did not exercise application SigV4; short-lived
credentials or an authorized AWS execution environment are still needed for
that check. SEC ingestion requires `SEC_USER_AGENT`.
The live FRED vintage comparison has passed. SEC
`filed_at` uses the filing header's Eastern-time acceptance stamp converted to
UTC; the conversion and missing-header behavior have adapter tests, while live
SEC endpoint validation still needs `SEC_USER_AGENT`.

Hosted run [49607732744](https://github.com/NielHitesh001/md_platform/actions/runs/49607732744)
at `5088b4f` passed the Linux C++ build, regression suite (including OS-affinity
and allocator-coverage checks), ASan, UBSan, and TSan. Clang-tidy, Python pytest,
Ruff, and ShellCheck also passed. The earlier TSan packet-count failure was
resolved by pacing the synthetic UDP profile at 1 ms per datagram.

The Git-history decision is to leave history unchanged: the exposed path was
scrubbed from current files, contained no credentials, and a rewrite cannot
retract copies of this public repository. Details are in
[`docs/audit/HISTORY_EXPOSURE.md`](docs/audit/HISTORY_EXPOSURE.md).

## Phase 2 Update (2026-12-14)

Phase 2 extends the local lifecycle with deterministic ITCH execution
aggregation into exchange-session daily OHLCV bars, MDSEG1 little- and
big-endian envelope decoding, aggregate data-quality checks, and an S3 prefix
recovery command backed by immutable-object SHA-256 checkpoints. The recovery
path can restart after event persistence and finish aggregation, validation,
Parquet/CSV/JSONL exports, and verified processed-object uploads without
reimporting the same segment. The Moto-backed test exercises this interruption
and resume path end to end. Kernel receive timestamps now use realtime
nanoseconds, which lets the aggregator derive a local market date for ITCH
nanoseconds-since-midnight timestamps. Format and timestamp contracts are in
[cpp/docs/MDSEG1_FORMAT.md](cpp/docs/MDSEG1_FORMAT.md).

Aggregation currently consumes ITCH equity execution actions only, uses the
configured venue calendar/timezone and regular session, sorts out-of-order
records, deduplicates venue sequences, reports sequence gaps/out-of-session
records, and marks open sessions partial. It cannot infer trades from order
book changes or establish that a no-trade interval is a feed gap. Exchange
sequence recovery remains unavailable because no replay endpoint is connected;
S3 prefix recovery only reprocesses archived segments. Big-endian decoding is
covered by synthetic fixtures, not a captured producer object.

The AWS S3 integration test is opt-in via `MARKETDATA_AWS_TEST_BUCKET` and was
not run without an explicitly configured test bucket and credentials. Live
Tiingo/FRED tests likewise require their API keys. No production AWS object or
configuration was changed. The local history remains 10 ahead / 8 behind
`origin/main`; see [the Phase 2 Git reconciliation report](docs/audit/PHASE2_GIT_RECONCILIATION.md).


## Phase 1 Verification (Historical, 2026-12-14)

Phase 1 added a libcurl SigV4 S3 transport with signed HEAD size verification,
local Moto integration coverage, price revision history,
repeated benchmark sampling, and versioned timestamped exchange-neutral capture
replay. Legacy length-prefixed MoldUDP64 captures remain readable. Replay is
incremental, validates truncation and timestamp order, supports speed pacing,
and can be paused/resumed with SIGUSR1. S3 is disabled in the bundled config.

Final local validation: `uv run pytest -q` (49 passed, 2 credential-gated live
provider tests skipped), Ruff, lockfile and diff checks, strict runtime build,
all 22 C++ regression programs, both UDP runtime profiles, and valid/corrupt
replay integration passed. The complete AddressSanitizer suite passed,
including runtime profiles and replay tests. Release packaging produced a
43-file archive. The three-run benchmark gate passed; sampled medians varied by
workload, so results remain host-specific regression signals rather than a
performance claim.

The local S3 test verified a signed PUT, signed HEAD size check, GET contents,
connection failure classification, and one C++ runtime segment uploaded into
Moto. It did not exercise AWS or another remote provider. Only static AWS
environment credentials (plus optional session token) are supported; profile,
web identity, and instance-role credential discovery are not implemented.

Docker is installed but its daemon is unavailable; the local S3 server was
Moto. AWS credentials and Tiingo/FRED API keys were absent, so remote S3 and
actual provider requests could not be validated. Linux hosted CI and production
qualification remain unverified. The C++ suite ran on macOS arm64 with the host
Python 3.15.2; this does not establish the configured Python 3.12 environment
or Linux behavior.

## Phase 2 Verification (2026-12-14)

- Python: `uv run pytest -q -rs` — 54 passed, 3 skipped. Skips were the
  credential-gated Tiingo and FRED live requests and AWS S3 integration because
  `MARKETDATA_AWS_TEST_BUCKET` was unset.
- C++: `python3 cpp/tests/run_regression_suite.py` — all 22 regression programs
  passed, runtime endpoint and replay checks passed, and benchmark regression
  gates passed on this host.
- Static checks: Ruff, `uv lock --check`, and `git diff --check` passed.
- Moto end-to-end recovery: C++ UDP ingestion archived two events, Python
  persisted and replayed the segment after a simulated mid-pipeline interruption,
  created one expected OHLCV bar, verified exports and uploaded artifacts, and
  recognized the checkpoint on a second prefix scan.

These results establish local prototype behavior. They do not establish AWS
compatibility, live provider health, Linux behavior, or production readiness.

The local lifecycle executes end to end through verified MDSEG1 S3 upload,
Python import, DuckDB/Parquet, quality checks, exports, and verified artifact
upload. Phase 2 extends that flow with daily-bar aggregation and S3 segment
recovery with digest checkpoints. The GUI can inspect and export imported events
and aggregate bars. The C++ exchange recovery client still only logs requests,
so no exchange replay API or snapshot recovery service is connected. Live Tiingo/FRED code is
implemented with authenticated HTTP, normalization, timeout/retry/rate-limit
handling, but actual provider requests were not validated without API keys.

The checkout remains `main` ahead 10 and behind 8 of `origin/main`. Both sets of
commits remain in the repository. Several remote-only fixes touch files also
modified in the working tree, including the runtime, ITCH adapter, archive
metrics, and FRED adapter. No merge, pull, reset, or history rewrite was done;
resolve those overlaps in a clean, reviewed integration step before pushing.

**This is not release qualification.** Historical results below are evidence of earlier runs, not a substitute for testing a release artifact.

This report records implementation state and verification boundaries. It does not certify production readiness. Historical run logs are retained under `validation/`; they are evidence of those recorded runs, not a substitute for repeating them on a release artifact.

## Implemented components

- C++20 feed parsing, packet-ordered MoldUDP64 recovery, fixed-capacity rings, per-partition workers, runtime configuration, health/metrics endpoints, and signal-driven drain code are present in `cpp/`.
- The regression runner discovers C++ test programs, exercises UDP and replay runtime profiles, and compiles `md_runtime_main.cpp`.
- Python adapters, DuckDB/Parquet storage, point-in-time queries, and quality checks are present in `marketdata/`.
- The runtime has a real S3-compatible SigV4 transport tested against local Moto. AWS console object access passed a small upload/download probe in the private test bucket; the runtime's signed requests, AWS credential configuration, and IAM policy remain unverified.
- File replay and configurable UDP MoldUDP64 re-request/response ingestion are implemented. Production venue connectivity still needs deployment configuration and validation.

## Historical evidence

- `validation/regression_20261206T100032Z.txt` records 18/18 C++ test programs passing and four benchmark measurements. These are host-specific microbenchmark results, not latency guarantees.
- `validation/live_ingest_20261206T100032Z.txt` records a simulated UDP loss/reordering test. Its initial invalid-address diagnostics are present in the log; the later summary reports the integration assertions passed.
- `validation/DRILL_REPORT.md` records a previous release drill. The original extracted artifact and process are not retained, so this audit cannot independently reproduce those historical steps from that report.
- The previous report's zero-allocation claim lacked allocation-counter evidence. Treat zero allocation as a design goal until measured.

## Remaining production work

Remaining external qualification includes SEC live-ingestion validation, remote S3 verification, and production venue replay. The FRED initial-release/vintage comparison passed; the platform is not production-qualified.
