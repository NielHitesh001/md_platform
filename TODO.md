# Future Ideas (TODO)

- ~~Total-return dividend adjustment mode in `adjust_prices`.~~ Implemented with backward dividend factors; invalid or insufficient prior-close inputs fail explicitly.
- ~~SEC EDGAR XBRL fundamentals ingestion.~~ Mapped company-facts ingestion uses original filing-header acceptance times, converted from Eastern time to UTC; live endpoint validation still needs `SEC_USER_AGENT`.
- ~~DuckDB/Parquet partition compaction.~~ `marketdata compact-parquet` publishes year partitions to a new directory.
- ~~Exchange-specific daily close timestamps.~~ CSV/Tiingo ingestion derives nullable `session_close` values from exchange calendars; point-in-time queries apply close and ingestion-time filters.
- ~~Automated securities-master resolution.~~ Added current SEC ticker/exchange/CIK lookup; FIGI/ISIN mapping and historical listing dates are outside this source.
- ~~Implement a real S3-compatible transport.~~ libcurl SigV4 transport and Moto tests pass. A private AWS test bucket is ready, and an AWS console upload/download round-trip passed; live application SigV4 verification still needs short-lived credentials or an authorized AWS execution environment.
- ~~Per-partition runtime worker threads.~~ Bounded worker queues, configured Linux CPU affinity, migration barriers, and queue-pressure metrics are implemented; Linux regression, affinity, allocator, ASan, UBSan, TSan, and clang-tidy checks passed in [hosted run 49699761682](https://github.com/NielHitesh001/md_platform/actions/runs/49699761682).
- ~~Live MoldUDP64 replay/recovery implementation.~~ Runtime sends UDP re-requests, ingests retransmission datagrams from the same socket, and merges packets before ITCH decoding. The 1,000-message loopback loss test recovered all sequences; a production Nasdaq endpoint/session is not configured.
- ~~Validate FRED initial-release timestamps against provider vintages.~~ Live CPIAUCSL observations for January–March 2024 matched `output_type=1` values at each `output_type=4` initial vintage; FRED supplies dates rather than intraday publication times, so UTC end-of-day remains a conservative boundary.
- Run live SEC ingestion and timestamp comparison with a filing header; `SEC_USER_AGENT` is not configured.
- Verify application SigV4 transport against the dedicated AWS bucket once short-lived credentials or an authorized AWS execution environment are available. CloudShell creation is pending account verification.
- ~~Decide whether to rewrite exposed paths in Git history.~~ Leave the scrubbed shared history unchanged; it contains local path context but no credentials, and rewriting would invalidate refs without retracting public copies.
