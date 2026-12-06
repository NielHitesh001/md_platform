# marketdata

A local, single-machine, point-in-time-safe market data store for equities and macroeconomic series built on Python 3.12, DuckDB, Parquet, Polars, and Pydantic.

## Why Polars

This project uses **Polars** instead of pandas for data transformations because it enforces strict column types/schemas, avoids implicit index alignment bugs, and interoperates with DuckDB and Parquet via Apache Arrow with minimal overhead. (`pandas_market_calendars` outputs are converted directly to Python `date` sets.)

## Setup

```bash
uv sync --python 3.12 --extra dev
```

Set API keys via environment variables when using live HTTP adapters (never hardcoded or logged):

```bash
export TIINGO_API_KEY="your-tiingo-key"
export FRED_API_KEY="your-fred-key"
```

### CLI Usage

```bash
# Initialize DuckDB tables
uv run marketdata init

# Ingest from CSV, Tiingo, or FRED
uv run marketdata ingest --source csv --file tests/fixtures/prices_sample.csv
uv run marketdata ingest --source tiingo --tickers AAPL,MSFT --start 2024-01-02 --end 2024-01-31
uv run marketdata ingest --source fred --series CPIAUCSL,GDP

# Run data quality checks (writes failures to quality_log)
uv run marketdata validate
```

Run the test suite and linter:

```bash
uv run pytest -v
uv run ruff check .
```

## Point-in-Time Rules & Conservative Assumptions

1. **Mandatory publication timestamps**: Every row in `fundamentals` (`filed_at`) and `macro_series` (`released_at`) must carry a UTC `TIMESTAMPTZ`.
2. **`as_of(ts)` query helper**:
   - `fundamentals`: returns only rows with `filed_at <= ts`, selecting the latest filing per `(security_id, period_end, metric)` to support restatements without lookahead bias.
   - `macro_series`: returns only rows with `released_at <= ts`, selecting the latest release per `(series_id, observation_date)`.
   - `index_membership` / `securities`: filters by `start_date <= ts.date() <= end_date` (or `valid_from` / `valid_to`, where `NULL` means open-ended).
   - `prices_daily`: filters by `date <= ts.date()` and `ingested_at <= ts`.
3. **Conservative fallback for FRED release timestamps**: When FRED `/release/dates` provides release dates, observations are matched to the earliest release date on or after `observation_date` (at `13:30:00Z`). If no release schedule is returned, `realtime_start` (or `observation_date`) at `23:59:59Z` is used so data is never exposed earlier than its known availability.
4. **Raw prices vs. adjustments**: `prices_daily` stores raw OHLCV bars. `corporate_actions` stores splits (`value = new_shares / old_shares`, e.g. `4.0` for a 4-for-1 split), dividends, and mergers. Use `adjust_prices(prices_df, actions_df)` to derive split-adjusted prices.
5. **No silent drops**: Invalid rows during adapter parsing or `validate` checks are logged to `quality_log` with `table_name`, `rule_name`, `offending_key`, `reason`, and `logged_at`.
6. **Idempotent ingestion**: Loaders deduplicate by primary key and perform transactional `DELETE + INSERT` upserts so rerunning the same load produces the same database state.

## CSV Column Format

`CsvAdapter` defaults to `prices_daily` with required columns:

```text
security_id,date,open,high,low,close,volume
```

Optional columns: `adj_close`, `source`. It also supports `macro_series`, `fundamentals`, and `corporate_actions` via `--table`.

## How to Add a New Adapter

1. Create a new module in `marketdata/adapters/` subclassing `BaseAdapter` (`marketdata/adapters/base.py`).
2. Implement `fetch(...) -> AdapterResult`, returning a Polars DataFrame in the canonical table schema (`marketdata/schema/ddl.py`) and any parse/validation failures as `QualityIssue` items in `ValidationReport`.
3. **Never write to DuckDB or Parquet inside an adapter** — pass the returned `AdapterResult` to `ingest_result(store, result)` in `marketdata/ingest/loader.py`.
4. Read any credentials exclusively from environment variables via `MarketDataConfig` (`SecretStr`).
5. Add unit tests using mocked HTTP responses (`httpx.MockTransport`) or local fixtures.
