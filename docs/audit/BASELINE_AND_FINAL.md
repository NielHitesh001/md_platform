# Baseline and final verification

Audit date: 2026-12-06. Baseline was run in a detached worktree at original `5eb8261`. Follow-up verification below reflects commits `e0d7731`, `ea9d7ad`, and `427d56c`. The historical `validation/*.txt` files are retained as previous run records; they contain no local usernames, absolute workspace paths, or machine hostnames. New follow-up results were run interactively and were not saved as raw logs. PASS means completed successfully in the named environment; NOT RUN means no reliable evidence is available.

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
| Ubuntu 24.04 (CI) | pinned `g++-13` strict build, regression suite, ASan, UBSan, TSan, Linux affinity mask test, and `clang-tidy-18` job | Configured in `.github/workflows/ci.yml`; hosted run pending, so Linux execution is NOT YET VERIFIED. |

## Commands and outcomes

| Check | Baseline | Final | Evidence / notes |
|---|---|---|---|
| `uv sync --python 3.12 --extra dev` | PASS | PASS | `uv_sync.log`; final clean resolution/check |
| README strict C++ single-file build (`c++ -std=c++20 -O3 -Wall -Wextra -Werror ... md_runtime_main.cpp`) | PASS | PASS | Single-file command links successfully; final also adds `-Wshadow -Wconversion -Wpedantic` |
| `./build/md_runtime --version` | PASS | PASS | version is `1.0.0`, contract `v1.0`, wire `v1` |
| `./build/md_runtime --oneshot --metrics` | NOT RUN | PASS | starts HTTP and exits; no feed packets required |
| `python3 cpp/tests/run_regression_suite.py` | PASS | PASS | Baseline had 18 programs; follow-up discovers 21 programs, including allocation, affinity, and deadline tests. Follow-up worst benchmark delta +27.86%, within the host-specific +35% gate. |
| `python3 cpp/scripts/package_release.py` | PASS | PASS | final manifest includes 39 staged files; package output checked twice for deterministic hash |
| `uv run pytest -v` | PASS (21) | PASS (27 passed, 2 skipped) | Live Tiingo/FRED tests are skipped because credentials were not supplied; other tests cover adapter retry/redaction, FRED boundary, split, and idempotence behavior. |
| `uv run ruff check .` | FAIL (5 E501) | PASS | all checks passed |
| `uv run marketdata init` | PASS | PASS | local DuckDB initialization |
| `uv run marketdata ingest --source csv --file tests/fixtures/prices_sample.csv` | PASS | PASS | local CSV path; no live API credentials involved |
| `uv run marketdata validate` | PASS | PASS | final reports zero issues for fixture data |
| `python3 cpp/tests/run_sanitizers.py address` | NOT RUN | PASS | separate ASan build for all 18 programs and runtime compilation |
| `python3 cpp/tests/run_sanitizers.py undefined` | NOT RUN | PASS | separate UBSan build for all 18 programs and runtime compilation |
| `python3 cpp/tests/run_sanitizers.py thread` | FAIL (8 races) | PASS | original reported races in recovery state/partition ownership; final full TSan suite includes live UDP, concurrent HTTP metrics and archive failure path |
| ShellCheck all fenced Markdown Bash blocks | FAIL (1 invalid `kill -TERM <pid>` example) | PASS | final helper passed all fenced Bash blocks |
| ShellCheck `.sh` files | PASS (none found) | PASS (none found) | inventory contains no shell script files; Python helper invokes ShellCheck for Markdown blocks |
| Relative Markdown links | PASS | PASS | checked referenced relative paths exist |
| clang-tidy | NOT RUN | NOT RUN locally | Binary unavailable on this host; `.clang-tidy` and Linux CI job added. No hosted result is claimed. |
| Live Tiingo/FRED requests | NOT RUN | NOT RUN | No provider credentials/service qualification performed; integration tests were skipped. |

## Scope and limitations

- Historical `validation/DRILL_REPORT.md` PASS entries remain reports of a previous operator. The original package/process is absent, so current independent status for those exact drill steps is UNVERIFIABLE.
- The final TSan integration deliberately verifies unavailable archival writes: runtime exits with code 5 and reports `archival_flushed=false` when archival data is queued. A successful production S3 drain is not claimed.
- Replay over TCP, actual S3 persistence, live provider behavior, and per-partition runtime worker threads remain unimplemented or unverified. Linux affinity code is implemented and has a mask-verification test, but awaits Linux CI execution. macOS remains validation-only.
- Allocation counting now passes for warmed SPSC push/pop, envelope construction, and partition fan-out. This does not cover every adapter, recovery, runtime, or library path; broader zero-allocation behavior is unverified.
- `force_exit_timeout_ms` is enforced with a process-level watchdog. A blocked shutdown exits abruptly with code 6; this does not guarantee persistence of queued data.
- FRED release timestamp fallback tests verify current heuristics, not actual vintage publication availability.
- No dependency was added. `pyproject.toml` remains aligned to the existing C++ platform release version `1.0.0`.

