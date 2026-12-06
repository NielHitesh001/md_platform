# Baseline and final verification

Audit date: 2026-12-06. Baseline was run in a detached worktree at the original `5eb8261`; final results are fresh runs after edits. Raw command logs are checked in under `logs/baseline/` and `logs/final/`. A status of PASS means the command completed successfully in the recorded environment. NOT RUN means no reliable local evidence was available.

## Toolchain

| Item | Baseline/final environment |
|---|---|
| OS / architecture | macOS Darwin 27.2, arm64 |
| Compiler | Apple clang 21.0.0 (`c++`) |
| C++ standard | C++20 compile probe and project strict builds passed |
| Python host | 3.15.2; project environment selected Python 3.12.0 via uv |
| uv | 0.11.7 |
| ShellCheck | 0.12.0 |
| clang-tidy | NOT RUN: unavailable on this host |

## Commands and outcomes

| Check | Baseline | Final | Evidence / notes |
|---|---|---|---|
| `uv sync --python 3.12 --extra dev` | PASS | PASS | `uv_sync.log`; final clean resolution/check |
| README strict C++ single-file build (`c++ -std=c++20 -O3 -Wall -Wextra -Werror ... md_runtime_main.cpp`) | PASS | PASS | Single-file command links successfully; final also adds `-Wshadow -Wconversion -Wpedantic` |
| `./build/md_runtime --version` | PASS | PASS | version is `1.0.0`, contract `v1.0`, wire `v1` |
| `./build/md_runtime --oneshot --metrics` | NOT RUN | PASS | starts HTTP and exits; no feed packets required |
| `python3 cpp/tests/run_regression_suite.py` | PASS | PASS | 18/18 test programs pass. Final performance deltas remained within configured +35% host-specific gate; worst observed final delta +27.92% |
| `python3 cpp/scripts/package_release.py` | PASS | PASS | final manifest includes 39 staged files; package output checked twice for deterministic hash |
| `uv run pytest -v` | PASS (21) | PASS (27) | final includes adapter retry/redaction, FRED boundary, split and idempotence coverage |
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
| clang-tidy | NOT RUN | NOT RUN | binary unavailable in environment |
| Live Tiingo/FRED requests | NOT RUN | NOT RUN | no provider credentials/service qualification performed |

## Scope and limitations

- Historical `validation/DRILL_REPORT.md` PASS entries remain reports of a previous operator. The original package/process is absent, so current independent status for those exact drill steps is UNVERIFIABLE.
- The final TSan integration deliberately verifies unavailable archival writes: runtime exits with code 5 and reports `archival_flushed=false` when archival data is queued. A successful production S3 drain is not claimed.
- Replay over TCP, actual S3 persistence, OS CPU affinity, per-partition runtime worker threads, live provider behavior, allocation counts and service-level latency guarantees remain unverified or unimplemented.
- The runtime accepts `force_exit_timeout_ms` as configuration but does not enforce it as an elapsed-time deadline; a blocking external sink can exceed it.
- FRED release timestamp fallback tests verify current heuristics, not actual vintage publication availability.
- No dependency was added. `pyproject.toml` was aligned to the existing C++ platform release version `1.0.0`.

