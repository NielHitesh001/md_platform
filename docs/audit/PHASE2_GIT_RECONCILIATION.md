# Phase 2 Git History Reconciliation Report

## Snapshot

- Common ancestor: `359ab9e5b160c9188992485029bbf092e12b4647`.
- Local `main`: 10 commits ahead of `origin/main`.
- `origin/main`: 8 commits ahead of local `main` (seven functional commits and one merge commit).
- The working tree was already dirty before Phase 2 and remains uncommitted. No merge, pull, rebase, reset, cherry-pick, or force-push was performed.

## Local-only commits

`d296a08`, `9a7078b`, `a05bfcf`, `e254e7d`, `7a92196`, `4c79b39`,
`b08b439`, `e24e051`, `d159e81`, and `56eb000`. They cover runtime resilience,
feed and I/O correctness, archive hardening, PIT behavior, telemetry, audit
evidence, and the GUI.

## Remote-only commits

| Commit | Change | Integration note |
| --- | --- | --- |
| `fd2c585` | ITCH unsupported-message sequence advancement and Delete decode | Inspect against local ITCH sequence semantics and adapter regression fixtures. |
| `b9b917c` | ITCH Replace old-book-value preservation | Compare payload ABI and book update behavior before applying. |
| `735f7ba` | ITCH order-table deletion and overflow metrics | Review table probe/deletion invariants with local order-table fixes. |
| `b7dd086` | Daily-price revision history and first-seen ingestion timestamp | Equivalent behavior was adopted into the dirty working tree and covered by `tests/test_store.py`; the commit is still remote-only in Git history. |
| `9c6d5cf` | FRED initial-release vintages and PIT filtering | Review together with local schema/PIT changes; confirm API response semantics. |
| `f9f676c` | Runtime archival polling and failure metric | Local runtime already polls archival; compare shutdown/drain and metric ownership. |
| `1927434` | Kernel receive timestamps with realtime fallback | Phase 2 adds kernel timestamp capture and realtime fallback locally; verify timestamp API behavior on Linux and macOS. |
| `16e6825` | Merge commit for the remote correctness branch | Preserve its parents if later integrating the remote series. |

## Dirty-file overlaps

Remote-vs-local diff paths overlapping the current working tree include:

`README.md`, `cpp/include/live_feed_ingest.hpp`, `cpp/include/platform_config.hpp`,
`cpp/include/s3_object_sink.hpp`, `cpp/src/md_runtime_main.cpp`,
`cpp/tests/run_regression_suite.py`, `cpp/tests/run_sanitizers.py`,
`cpp/tests/test_chaos_stress.cpp`, `cpp/tests/test_runtime_e2e.py`,
`cpp/tests/test_s3_object_sink.cpp`, `docs/audit/BASELINE_AND_FINAL.md`,
`marketdata/gui.py`, `marketdata/quality/checks.py`, `marketdata/schema/ddl.py`,
`marketdata/store/duckdb_store.py`, `marketdata/store/pit.py`, `pyproject.toml`,
`tests/test_quality.py`, and `tests/test_store.py`.

Several same-feature changes are semantically overlapping even when the exact
path is not dirty: the remote ITCH adapter commits build on local adapter and
payload work; FRED revisions affect the PIT contract; archive polling touches
runtime lifecycle. An automatic merge could therefore change behavior without
producing textual conflicts. Both histories and all working-tree changes remain
available for a deliberate integration.

## Integration recommendation

Create a reviewed comparison against each remote-only commit, preserving
compatible fixes and resolving semantic differences in small commits. Run the
full C++/Python suites and inspect the `CanonicalEnvelope` / MDSEG1 compatibility
after any ITCH or payload change. Reconcile only after review; this report does
not authorize a history rewrite or remote update.
