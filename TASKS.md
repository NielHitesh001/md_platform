# Tasks

## Active

- [ ] **Implement per-partition runtime worker threads** - preserve hot-symbol migration ownership and bounded backpressure.
- [ ] **Finish live exchange replay/recovery** - connect a venue replay service and apply recovered sequences before accepting later feed data.
- [ ] **Rerun hosted Linux TSan after the paced UDP fix** - the 1 ms pacing fix is local; the last hosted run failed its end-to-end packet-count assertion before this change, and an updated CI ref is required.
- [ ] **Validate FRED initial-release vintages** - compare adapter dates against ALFRED/provider data.
- [ ] **Audit SEC acceptance timestamps** - compare submissions API values against original filing headers before treating them as exact point-in-time instants.
- [ ] **Verify S3 against AWS or a remote compatible store** - local Moto path is already passing.

## Waiting On

- [ ] **FRED provider-vintage access** - an API key is not configured in this workspace; FRED's API exposes vintage dates, not intraday publication times.
- [ ] **Remote object-store validation** - needs a non-production test bucket and credentials.
- [ ] **Venue replay implementation and validation** - needs the target exchange/session and retransmission endpoint; recovery ordering must keep missed sequences ahead of later live data.
- [ ] **SEC live-ingestion validation** - needs `SEC_USER_AGENT` with an identifying app name and contact address.

## Someday

## Done

- [x] ~~Total-return dividend adjustment mode~~ (2026-12-15)
- [x] ~~SEC EDGAR XBRL fundamentals adapter and current securities resolver~~ (2026-12-15)
- [x] ~~DuckDB year-partitioned Parquet compaction~~ (2026-12-15)
- [x] ~~Exchange-calendar price close timestamps and PIT filtering~~ (2026-12-15)
- [x] ~~Local SigV4 S3 transport verification against Moto~~ (2026-12-15)
- [x] ~~Linux affinity, clang-tidy, and allocator-coverage CI checks~~ (passed in hosted run 49472704480; TSan still needs rerun after its pacing fix)
- [x] ~~Decision to leave scrubbed local paths in shared Git history~~ (2026-12-15)
