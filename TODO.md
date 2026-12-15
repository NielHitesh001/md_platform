# Future Ideas (TODO)

- ~~Total-return dividend adjustment mode (`include_dividends=True`) in `adjust_prices` using backward ratio adjustment `1 - dividend / prev_close`.~~ Implemented in `marketdata/store/adjustments.py`; invalid or insufficient dividend inputs fail explicitly.
- ~~SEC EDGAR XBRL adapter for automated `fundamentals` ingestion.~~ Added mapped company-facts ingestion using submissions `acceptanceDateTime`; live timestamp reconciliation against original filing headers remains pending.
- ~~DuckDB `COPY ... TO ... (FORMAT PARQUET)` partition compaction for large multi-year `prices_daily` histories.~~ Added `marketdata compact-parquet`, which publishes year partitions to a new directory.
- ~~Exchange-specific trading-hour close timestamps for `prices_daily` point-in-time alignment.~~ Added nullable `session_close`, exchange-calendar derivation for CSV/Tiingo ingestion, and a PIT filter; legacy rows without the field retain the previous rule.
- ~~Automated `securities` master resolution (ticker/FIGI/ISIN mapping over time).~~ Added an SEC ticker/exchange/CIK snapshot resolver; FIGI/ISIN identifiers and official historical listing dates are not supplied by this directory.
- ~~Implement a real S3-compatible transport.~~ The libcurl SigV4 transport and Moto tests exist; verification against AWS or another remote service still needs credentials and a bucket.
- Complete and verify live exchange replay/recovery. A MoldUDP64 request sender exists, but runtime response ingestion and a real venue endpoint are not connected.
- Implement per-partition runtime worker threads; the current runtime processes feed events on one main thread.
- Validate FRED initial-release dates against provider vintages. The adapter uses `output_type=4`; provider-vintage credentials are not available in this workspace. Hot-path allocation-counter coverage measures warmed SPSC push/pop, envelope construction, and partition fan-out, not the complete library.
- ~~Decide whether to rewrite exposed local paths in Git history.~~ Decision: do not rewrite. The committed files are scrubbed, the history contains local path/username context but no credentials, and the repository is public; rewriting shared history would invalidate collaborators' refs without retracting copies already made.
