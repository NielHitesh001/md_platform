# Regression evidence for audit findings F1–F20

Baseline means a detached worktree at `359ab9e`; HEAD means the follow-up tree at
`e24e051` plus the uncommitted follow-up changes in this chat. C++ regression
tests and Python tests below were run on both sides where possible. Baseline
tests were copied into a temporary source file or temporary worktree; no commit
history was changed.

| Finding | Regression test | `359ab9e` | HEAD |
|---|---|---|---|
| F1 Archive ring drain/readiness | `test_runtime_e2e.py` (4,199 UDP packets, readiness monitor) | FAIL: `archive_events_consumed_total=0`, archive fill reached 1.0, readiness was false | PASS: paced and unpaced; readiness stayed HTTP 200 |
| F2 Mid-session start and sequence gap | `test_runtime_e2e.py` (first sequence 1000, one omitted sequence) | FAIL: readiness was false from the first-sequence gap; stale range stayed unrecovered | PASS: one gap notice; readiness stayed 200 and stale telemetry remained observable |
| F3 Graceful SIGTERM exit | `test_runtime_e2e.py` plus 10-packet SIGTERM probe | FAIL: process exited 5; `archival_flushed=false` | PASS: in-memory test sink flushed; exit 0 |
| F4 Reordering/resynchronization | `test_bounded_reorder_and_large_jump_resync` | FAIL: forwarded sequence assertion (late packets were discarded) | PASS |
| F5 Venue-level stale range | `test_sequence_gap_marks_venue_stale` | FAIL: replay request named only the post-gap instrument, not venue 0 | PASS |
| F6 ITCH Delete/Replace book updates | `test_itch_delete_and_replace_update_book` | FAIL: Delete/Replace decoding and book assertion | PASS |
| F7 ITCH/LSE order-table reuse | `test_itch_order_table_reuses_terminal_slots`; `test_lse_order_table_reuses_terminal_slots` | FAIL: terminal event decode/size assertion; ITCH Delete was unsupported | PASS; 100,000 add/delete cycles, zero overflow |
| F8 Recovery snapshot replacement | `test_recovery_snapshot_replaces_book_state` | FAIL: recovered snapshot book assertion | PASS |
| F9 Migration state handoff/order | `test_hot_symbol_migration_hands_off_book_and_conflation_order` | FAIL: migrated book size assertion | PASS |
| F10 Remote batch bounds | `test_remote_batch_stays_bounded_after_backpressure` under ASan | FAIL: AddressSanitizer stack-buffer-overflow | PASS |
| F11 Socket partial-send/SIGPIPE handling | `test_socket_sender_resumes_partial_frames_and_suppresses_sigpipe` | FAIL: isolated baseline run timed out after 20 s | PASS |
| F12 Exclusive create/short attach | `test_named_shm_exclusive_create_and_short_attach` | FAIL: baseline lacks the checked region-size predicate; test fails to compile against it | PASS; strict suite and ASan |
| F13 Unique archive object keys | `test_segment_keys_do_not_collide_on_reused_local_ids` | FAIL: equal-key assertion | PASS |
| F14 Partial archive segment flush | `test_next_components` sparse-agent case | FAIL: `sparse_sink.put_calls == 1` assertion after the age interval | PASS |
| F15 Retry-safe tee and audit sinks | `test_tee_sink_does_not_duplicate_failed_segments`; `test_audit_sink_records_only_successful_uploads` | FAIL: local records appeared before downstream success | PASS |
| F16 FRED initial-release vintage | `test_fred_requests_initial_release_vintage` | FAIL: request/response contract assertion | PASS |
| F17 Backfilled as-of visibility | `test_historical_backfill_is_available_by_bar_date` | FAIL: expected historical row was not visible | PASS |
| F18 Finite quality and split adjustment | `test_non_finite_prices_and_volume_are_rejected`; `test_adjust_prices_preserves_vendor_adjusted_close`; `test_adjust_prices_rejects_invalid_split_factor` | FAIL: 6 cases (non-finite, overwritten adjusted close, invalid factors) | PASS: all 6 cases |
| F19 Duplicate-key quality log | `test_upsert_logs_dropped_duplicate_keys` | FAIL: no duplicate-drop row in `quality_log` | PASS |
| F20 Monotonic latency telemetry | `test_next_components` (`MultiHopLatencyTracker` checks) | FAIL: unrelated-clock hop histogram was populated | PASS: unknown intermediate hops remain unreported; end-to-end sample is retained |

The baseline Python run used the HEAD regression cases copied into the detached
`359ab9e` worktree. Nine selected cases failed there; the same selection passed
on HEAD (`9 passed`). The baseline F12 test intentionally checks the new size
predicate as well as the named mapping path because macOS rejects an oversized
mapping before the old implementation can demonstrate the Linux SIGBUS case.

## F1–F3 runtime integration details

The committed integration harness exercises the real executable using its
`--test-archive-sink` in-memory sink, avoiding S3. It sends 4,199 datagrams from
sequence 1000 through 5199, omits sequence 2001, reorders 3800/3801/3802, and
runs both unpaced and at 40 μs spacing. The sink summary checks every transmitted
sequence using count, sum, and XOR; the only absent sequence is the deliberately
dropped datagram. One separate gap notice is expected. `/readyz` is polled during
traffic, the archive failure counter must remain zero, and SIGTERM must return 0.

The 64-entry holdback also exposed a follow-up boundary defect: the 65th packet
was processed before freeing a pending slot, advancing the expected sequence
and stranding the prior 64 buffered packets. The feed owner now drains the
oldest packet before handling input when the window is full. The end-to-end
unpaced profile failed before this correction (4,136 archived events from 4,200
expected including the gap notice) and passes afterward (4,200 archived).

## Hot-path microbenchmarks

The same small C++20 microbenchmark source was compiled against `359ab9e` and
HEAD with `-O3 -DNDEBUG`; each measurement ran five fresh processes over 250,000
events. Values below are medians in ns/event. They are local single-threaded
measurements, not CI performance guarantees.

| Change | Workload | Baseline | HEAD | Delta |
|---|---|---:|---:|---:|
| Reorder/arbitration | Contiguous `MarketDataPlatform::on_feed_packet` events | 26.26 | 27.14 | +3.3% (+0.88 ns) |
| ITCH order table | 125,000 Add/full-Execute pairs, average per event; HEAD releases terminal orders | 5.30 | 4.94 | −6.9% (−0.36 ns) |
| LVC | Repeated `LatestValueCache::upsert` for one instrument | 14.39 | 13.36 | −7.1% (−1.03 ns) |

The reordered feed path now caches the oldest queued timestamp so the ordinary
contiguous path does not rescan pending entries. Its remaining measured cost is
under 1 ns/event. The order-table cycle includes terminal-order cleanup and
tombstone bookkeeping; the 100,000-cycle regression verifies that the table
does not degrade into overflow. These short-run deltas are within local
run-to-run variation; the measurements show no avoidable throughput penalty.

After reducing the reorder holdback from 1 ms to 100 μs and caching the oldest
pending timestamp, the latency gate ran five complete times. For the gated
worst case (`8S+4F 50%-skew`, 35% ceiling), deltas were +29.76%, +32.49%,
+32.20%, +31.86%, and +31.92% (min +29.76%, median +31.92%, max +32.49%). All
five runs passed.

## Sanitizer and CI results

`run_regression_suite.py` now runs the real-runtime integration after compiling
the runtime, and `run_sanitizers.py` does the same for each sanitizer. On this
workstation, `address`, `undefined`, and `thread` each passed the paced and
unpaced profiles. CI already invokes all three sanitizer runners, so this
integration runs in the existing Ubuntu job.

## L1 entitlement behavior

`test_l1_subscriber_does_not_receive_l3_equity_events` registers a conflated
L1-only subscriber and publishes an equity L3 order event. The subscriber gets
zero frames. The bus filters the event; it does not construct an L1/L2 view.
L1/L2 view construction remains a documented limitation.
