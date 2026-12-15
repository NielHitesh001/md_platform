# Tasks

## Active

- [ ] **Implement per-partition runtime worker threads** - preserve hot-symbol migration ownership and bounded backpressure.
- [ ] **Finish live exchange replay/recovery** - recommended target is Nasdaq TotalView ITCH 5.0 over MoldUDP64; implement packet-level ordered recovery before applying later live messages.
- [ ] **Validate FRED initial-release vintages** - compare adapter dates against ALFRED/provider data.
- [ ] **Audit SEC acceptance timestamps** - compare submissions API values against original filing headers before treating them as exact point-in-time instants.
- [ ] **Verify S3 against AWS or a remote compatible store** - local Moto path is already passing.

## Waiting On

- [ ] **FRED provider-vintage access** - `FRED_API_KEY` is not present in this process; FRED's API exposes vintage dates, not intraday publication times.
- [ ] **Remote object-store validation** - needs a non-production test bucket and credentials.
- [ ] **Venue replay implementation and validation** - needs the Nasdaq session and re-request server settings available to this deployment; the public protocol spec confirms UDP unicast replay responses.
- [ ] **SEC live-ingestion validation** - needs `SEC_USER_AGENT` with an identifying app name and contact address.

## Someday

## Done

- [x] ~~Total-return dividend adjustment mode~~ (2026-12-15)
- [x] ~~SEC EDGAR XBRL fundamentals adapter and current securities resolver~~ (2026-12-15)
- [x] ~~DuckDB year-partitioned Parquet compaction~~ (2026-12-15)
- [x] ~~Exchange-calendar price close timestamps and PIT filtering~~ (2026-12-15)
- [x] ~~Local SigV4 S3 transport verification against Moto~~ (2026-12-15)
- [x] ~~Hosted Linux affinity, TSan, clang-tidy, and allocator-coverage checks~~ (passed in run 49607732744 at `5088b4f`; Python tests, Ruff, and ShellCheck passed too)
- [x] ~~Decision to leave scrubbed local paths in shared Git history~~ (2026-12-15)
