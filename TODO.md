# Future Ideas (TODO)

- Total-return dividend adjustment mode (`include_dividends=True`) in `adjust_prices` using backward ratio adjustment `1 - dividend / prev_close`.
- SEC EDGAR XBRL adapter for automated `fundamentals` ingestion with exact `filed_at` timestamps.
- DuckDB `COPY ... TO ... (FORMAT PARQUET)` partition compaction for large multi-year `prices_daily` histories.
- Exchange-specific trading-hour close timestamps for `prices_daily` point-in-time alignment.
- Automated `securities` master resolution (ticker/FIGI/ISIN mapping over time).
- Implement and verify a real S3-compatible transport, an exchange replay client, and OS-level worker affinity before production deployment.
- Implement per-partition runtime worker threads; the current runtime processes feed events on one main thread.
- Validate FRED fallback timestamps against provider vintages. Hot-path allocation-counter coverage now covers warmed SPSC push/pop, envelope construction, and partition fan-out, not the complete library.
