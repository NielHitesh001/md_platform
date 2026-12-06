# Architectural Decision Record (ADR): Hot-Path Isolation & Extensibility

**Status**: Accepted  
**Scope**: `cpp/include/` Ultra-Low-Latency Market Data Platform

---

## ADR-001: Single-Writer Partitioning & Sequence-Preserving Hot-Symbol Migration
- **Context**: Sequential instrument hashing can cluster hot symbols onto a single shared partition, causing head-of-line blocking for co-located instruments.
- **Decision**: `MarketDataPlatform` partitions instruments across `NumSharedPartitions + NumFastLanePartitions` using `route_partition()`, and `HotSymbolRouter` performs two-phase sequence-preserving migration (`venue_seq <= cutoff` on old partition, `venue_seq > cutoff` on least-loaded fast-lane). If a fast-lane partition reaches `>= 0.90` fill or edge back-pressure, spillover migration moves subsequent sequences to a healthier fast-lane when available.
- **Consequences**: Zero locks on the writer path; deterministic ordering per instrument; scales horizontally across cores/NUMA nodes.

## ADR-002: Dual-Ring Fan-Out & Edge-Only Conflation
- **Context**: Machine-to-machine (M2M) consumers require every tick unconflated, while human/terminal UIs need conflated snapshots and archival requires rate-limited batching.
- **Decision**: Each `TickerPlantPartition` fans out to two lock-free `SpscRingBuffer`s (`dist_ring_` and `archive_ring_`). `ConflationEngine` sits strictly downstream of `poll_distribution()`, and `DistributionFanoutBus` enforces separate `publish_unconflated()` (SHM/RDMA) and `publish_conflated()` (TCP/gRPC) paths.
- **Consequences**: Slow UI or S3 archival consumers cannot stall M2M delivery or corrupt canonical book state.

## ADR-003: Seqlock-Guarded LVC & HotTickStore for Non-Interfering Queries
- **Context**: Snapshot and recent-tick queries must not block or contend with real-time partition writers.
- **Decision**: `LatestValueCache` (with `OrderBookL2<DepthLevels>`) and `HotTickStore` use per-slot `seq_lock` atomics. `HotTickStore` is populated exclusively via `HotStoreTeeSink` on the background archival thread, while `SnapshotAndHistoryService` merges `HotTickStore` with `IArchiveHistoryReader` for deeper S3/Parquet history.
- **Consequences**: Writers remain wait-free; query threads can retry optimistic reads without mutexes.

## ADR-004: Cold-Path Isolation for S3 Archival, Replay, and Control Plane
- **Context**: Network I/O (S3 uploads, TCP replay) and operational controls (health checks, graceful drain, entitlement updates) have unbounded latency.
- **Decision**: S3 uploads (`S3ObjectSink` + `IBackoffPolicy`) run behind `BackgroundUploadAgent` rate limiters; entitlements use double-buffered `EntitlementsCache` wait-free swaps; `ControlPlane` exposes `PlatformLifecycleState` (`Initializing`, `Ready`, `Draining`, `Stopped`) and `HealthStatus` without touching hot-path loops.
- **Consequences**: Cloud SDKs and control-plane endpoints can be swapped or extended independently of the core hot path.
