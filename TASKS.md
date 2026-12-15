# Tasks

## Active

- [ ] **Hosted Linux verification for this revision** - rerun affinity, TSan, clang-tidy, and allocator coverage after the partition-worker and replay changes.
- [ ] **Validate FRED initial-release vintages** - compare adapter dates against ALFRED/provider data.
- [ ] **Audit SEC acceptance timestamps** - compare submissions API values against original filing headers before relying on them as exact point-in-time instants.
- [ ] **Verify remote S3 transport** - run against a dedicated non-production bucket.
- [ ] **Validate live Nasdaq replay** - configure an authorized session/re-request endpoint and verify real venue recovery.

## Waiting On

- [ ] **FRED provider-vintage access** - FRED_API_KEY is not present in this process; initial-release API results identify dates, not intraday publication times.
- [ ] **Remote object-store validation** - needs a non-production test bucket and credentials.
- [ ] **Venue replay qualification** - the runtime is wired to UDP MoldUDP64 and passes loopback recovery; this deployment has no Nasdaq session, re-request endpoint, or network authorization configured.
- [ ] **SEC live-ingestion validation** - needs SEC_USER_AGENT with an identifying app name and contact address.

## Done

- [x] ~~Total-return dividend adjustments~~ (2026-12-15)
- [x] ~~SEC XBRL fundamentals ingestion and current securities resolver~~ (2026-12-15)
- [x] ~~DuckDB/Parquet partition compaction~~ (2026-12-15)
- [x] ~~Exchange-specific close timestamps~~ (2026-12-15)
- [x] ~~Local SigV4 S3 transport verification against Moto~~ (2026-12-15)
- [x] ~~Per-partition worker implementation and local migration regression~~ (2026-12-16; hosted Linux checks pending)
- [x] ~~Closed-loop MoldUDP64 recovery with local UDP replay server~~ (2026-12-16; production venue check pending)
- [x] ~~Decision to leave scrubbed local paths in shared Git history~~ (2026-12-15)
