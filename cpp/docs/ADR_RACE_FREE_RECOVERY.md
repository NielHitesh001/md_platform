# ADR: Race-Free Recovery Updates and LVC Snapshots

- **Status**: Accepted
- **Scope**: Internal C++ recovery coordination and latest-value cache storage

## Context

ThreadSanitizer found that a replay worker could call `on_recovery_reconciled()` while the feed thread mutated the same ticker partition. It also found reads of stale-state fields racing with feed updates. The LVC seqlock guarded ordinary non-atomic C++ fields; a sequence counter does not make concurrent ordinary reads and writes data-race-free under the C++ memory model.

## Decision

- Replay callbacks publish fixed-size recovery updates into a bounded MPSC mailbox. The feed owner applies snapshots to partitions and clears stale state only when the recovered sequence covers the recorded gap.
- A full mailbox increments a drop counter and leaves the instrument stale. A snapshot behind the recorded gap is rejected and counted.
- Recovery tracker fields use atomics for safe status queries.
- LVC payload and book snapshots are copied through atomic words and validated with a sequence counter. The writer keeps its mutable book local to the writer path.
- LVC capacity overflow is observable through `lvc_insert_failures_total`.

## Compatibility

The `CanonicalHeader`, `CanonicalEnvelope`, and wire v1 layout are unchanged. Recovery application is now deferred until the feed owner calls `poll_recovery_updates()` or processes the next feed packet. This closes the cross-thread write race without changing serialized data.

## Trade-off

Atomic snapshot publication adds work to the feed path. Local regression measurements remain host-specific and show variance; latency must be measured on target hardware before setting an SLA.
