# Tasks

## Active

- [ ] **Run live FRED initial-release vintage comparison** - the opt-in test compares `output_type=4` rows with `output_type=1` point-in-time values at each returned vintage date; documentation confirms initial-release and date-only semantics.
- [ ] **Run live SEC timestamp audit** - adapter now derives `filed_at` from each filing's original header and converts Eastern time to UTC; run a live sample with `SEC_USER_AGENT`.
- [ ] **Verify remote S3 transport** - run against a dedicated non-production bucket.
- [ ] **Validate live Nasdaq replay** - configure an authorized session/re-request endpoint and verify real venue recovery.

## Waiting On

- [ ] **FRED provider-vintage access** - `FRED_API_KEY` is absent from the shell and repository settings, so the live comparison test cannot run; FRED supplies vintage dates rather than intraday publication times.
- [ ] **Remote object-store validation** - needs a non-production test bucket and credentials.
- [ ] **Venue replay qualification** - the runtime is wired to UDP MoldUDP64 and passes loopback recovery; this deployment has no Nasdaq session, re-request endpoint, or network authorization configured.
- [ ] **SEC live-ingestion validation** - needs SEC_USER_AGENT with an identifying app name and contact address.

## Done

- [x] ~~Total-return dividend adjustments~~ (2026-12-15)
- [x] ~~SEC XBRL fundamentals ingestion and current securities resolver~~ (2026-12-15)
- [x] ~~DuckDB/Parquet partition compaction~~ (2026-12-15)
- [x] ~~Exchange-specific close timestamps~~ (2026-12-15)
- [x] ~~Local SigV4 S3 transport verification against Moto~~ (2026-12-15)
- [x] ~~Per-partition worker implementation and local migration regression~~ (2026-12-16)
- [x] ~~Hosted CI verification for partition workers, replay, and SEC timestamp changes~~ (2026-12-16; Linux GCC 13 strict build, C++ regression/affinity/allocator suite, ASan, UBSan, TSan, clang-tidy, pytest, Ruff, ShellCheck, and macOS build/regressions all passed; [run 49699761682](https://github.com/NielHitesh001/md_platform/actions/runs/49699761682))
- [x] ~~Use original SEC filing headers for exact acceptance timestamps~~ (header-based `filed_at`, Eastern-to-UTC conversion, and missing-header handling covered by adapter tests)
- [x] ~~Closed-loop MoldUDP64 recovery with local UDP replay server~~ (2026-12-16; production venue check pending)
- [x] ~~Decision to leave scrubbed local paths in shared Git history~~ (2026-12-15)
