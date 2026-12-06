# Architectural Decision Record (ADR): Hot-Path Isolation & Extensibility

**Status**: Accepted  
**Scope**: `cpp/include/` C++ market data library design. The runtime does not currently implement the full parallel production architecture described here.

---

## ADR-001: Single-Writer Partitioning & Sequence-Preserving Hot-Symbol Migration
- **Context**: Sequential instrument hashing can cluster hot symbols onto a single shared partition, causing head-of-line blocking for co-located instruments.
- **Decision**: `MarketDataPlatform` partitions instruments across `NumSharedPartitions + NumFastLanePartitions` using `route_partition()`, and `HotSymbolRouter` performs two-phase sequence-preserving migration (`venue_seq <= cutoff` on old partition, `venue_seq > cutoff` on least-loaded fast-lane). If a fast-lane partition reaches `>= 0.90` fill or edge back-pressure, spillover migration moves subsequent sequences to a healthier fast-lane when available.
- **Consequences**: Routing data structures are fixed-capacity and designed for one writer per partition. The runtime currently processes feed events on one main thread and does not create per-partition worker threads, so horizontal scaling is a design capability, not a verified runtime behavior.

## ADR-002: Dual-Ring Fan-Out & Edge-Only Conflation
- **Context**: Machine-to-machine (M2M) consumers require every tick unconflated, while human/terminal UIs need conflated snapshots and archival requires rate-limited batching.
- **Decision**: Each `TickerPlantPartition` fans out to two lock-free `SpscRingBuffer`s (`dist_ring_` and `archive_ring_`). `ConflationEngine` sits strictly downstream of `poll_distribution()`, and `DistributionFanoutBus` enforces separate `publish_unconflated()` (SHM/RDMA) and `publish_conflated()` (TCP/gRPC) paths.
- **Consequences**: Slow UI or S3 archival consumers cannot stall M2M delivery or corrupt canonical book state.

## ADR-003: Seqlock-Guarded LVC & HotTickStore for Non-Interfering Queries
- **Context**: Snapshot and recent-tick queries must not block or contend with real-time partition writers.
- **Decision**: `LatestValueCache` publishes snapshot words atomically and validates copies with a per-slot sequence counter. `HotTickStore` is populated through `HotStoreTeeSink`; `SnapshotAndHistoryService` can merge it with an `IArchiveHistoryReader` implementation.
- **Consequences**: LVC readers use bounded optimistic retries without mutexes. Allocation and latency properties still require target-host measurement.

## ADR-004: Cold-Path Isolation for S3 Archival, Replay, and Control Plane
- **Context**: Network I/O (S3 uploads, TCP replay) and operational controls (health checks, graceful drain, entitlement updates) have unbounded latency.
- **Decision**: S3 uploads can be supplied through `S3ObjectSink` + `IBackoffPolicy` behind `BackgroundUploadAgent` rate limiters; entitlements use `EntitlementsCache`; `ControlPlane` exposes lifecycle and health state. The bundled runtime rejects archival writes and logs replay requests instead of contacting external services.
- **Consequences**: Cloud SDKs and control-plane endpoints can be swapped or extended independently of the core hot path.

## Runtime Scope and Allocation Evidence

The runtime processes feed events on one main thread and does not run per-partition worker threads. Zero hot-path allocation remains a design goal; `test_hotpath_allocations.cpp` measures warmed SPSC push/pop, envelope construction, and `TickerPlantPartition` fan-out paths. This test does not establish zero allocation for adapters, recovery, runtime, or every possible code path.
