# Tasks

## Active

- [ ] **Run live SEC timestamp audit** - adapter now derives `filed_at` from each filing's original header and converts Eastern time to UTC; run a live sample with `SEC_USER_AGENT`.
- [ ] **Verify application S3 transport against AWS** - dedicated private bucket is ready; live libcurl SigV4 access still needs short-lived credentials or an authorized AWS execution environment.
- [ ] **Validate live Nasdaq replay** - configure an authorized session/re-request endpoint and verify real venue recovery.

## Waiting On

- [ ] **Remote object-store validation** - AWS console upload/download round-trip passed for a 24-byte probe in the dedicated bucket; application credentials are still unavailable. CloudShell creation is pending account verification.
- [ ] **Venue replay qualification** - the runtime is wired to UDP MoldUDP64 and passes loopback recovery; this deployment has no Nasdaq session, re-request endpoint, or network authorization configured.
- [ ] **SEC live-ingestion validation** - needs SEC_USER_AGENT with an identifying app name and contact address.

## Done

- [x] ~~Total-return dividend adjustments~~ (2026-12-15)
- [x] ~~SEC XBRL fundamentals ingestion and current securities resolver~~ (2026-12-15)
- [x] ~~DuckDB/Parquet partition compaction~~ (2026-12-15)
- [x] ~~Exchange-specific close timestamps~~ (2026-12-15)
- [x] ~~Local SigV4 S3 transport verification against Moto~~ (2026-12-15)
- [x] ~~Per-partition worker implementation and local migration regression~~ (2026-12-16)
- [x] ~~Hosted CI verification for partition workers, replay, and FRED adapter changes~~ (2026-12-16; Linux GCC 13 strict build, C++ regression/affinity/allocator suite, ASan, UBSan, TSan, clang-tidy, pytest, Ruff, ShellCheck, and macOS build/regressions all passed; [run 49702715112](https://github.com/NielHitesh001/md_platform/actions/runs/49702715112))
- [x] ~~Live FRED initial-release versus provider-vintage validation~~ (2026-12-16; CPIAUCSL Jan–Mar 2024 initial-release values matched point-in-time values at all three FRED vintage dates)
- [x] ~~Use original SEC filing headers for exact acceptance timestamps~~ (header-based `filed_at`, Eastern-to-UTC conversion, and missing-header handling covered by adapter tests)
- [x] ~~Closed-loop MoldUDP64 recovery with local UDP replay server~~ (2026-12-16; production venue check pending)
- [x] ~~Decision to leave scrubbed local paths in shared Git history~~ (2026-12-15)
