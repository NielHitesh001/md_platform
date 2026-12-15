# md_platform (`md_runtime` + `marketdata`)

Low-latency C++20 market data collection, normalization, recovery, and distribution platform (`md_platform` / `md_runtime` **v1.0.0**, Contract **v1.0**, Wire **v1**), paired with a Python `marketdata` analytical store whose tests cover selected point-in-time query and adjustment cases.

---

## C++20 Real-Time Platform (`cpp/`)

### Key Capabilities
- **Multi-Venue Ingestion**: Header-only adapters for NASDAQ ITCH 5.0 (`itch_adapter.hpp`), CME MDP 3.0 (`mdp_adapter.hpp`), OPRA (`opra_adapter.hpp`), and LSE MITCH (`lse_mitch_adapter.hpp`), plus hardened MoldUDP64/UDP live & recorded-feed ingestion (`live_feed_ingest.hpp`).
- **Deterministic Hot Path**: Lock-free SPSC rings, cache-line-aligned `CanonicalEnvelope` (128B), and hot-symbol fast-lane routing (`hot_symbol_isolation.hpp`). The runtime currently has no per-partition worker threads. In `test_hotpath_allocations.cpp`, the counter covers 1,000 steady-state iterations each of `SpscRingBuffer::try_push`, `SpscRingBuffer::try_pop`, `CanonicalEnvelope::set_payload<EquityL3Payload>`, and `TickerPlantPartition::process` on two routed partitions. It counts global C++ `operator new` calls on both platforms, plus calls to `malloc`, `calloc`, `realloc`, and `free` via GNU ld `--wrap` on Linux. macOS supports platform-specific dyld or malloc-zone interposition, but this test does not install those invasive hooks; it counts global C++ allocation operators only. Result: zero allocations observed in these paths under this counter; this says nothing about untested paths.
- **Gap Detection & Recovery**: Sequence gap detection, `kFlagStale` marking, replay requests (`IReplayClient`), and reconciliation (`recovery_engine.hpp`).
- **Runtime (`md_runtime`)**: Strict `key = value` configuration and CPU/NUMA assignment validation, embedded `/healthz`, `/readyz`, and Prometheus `/metrics` HTTP server (`runtime_http_server.hpp`), and `SIGTERM`/`SIGINT` drain. There are no per-partition worker threads. On Linux, requested affinity applies only to the single runtime thread; macOS is validation-only, and no performance effect has been measured.
- **Distribution & Archival**: Shared-memory IPC transport (`shm_ipc_transport.hpp`), conflation (`conflation_engine.hpp`), entitlements (`entitlements_gateway.hpp`), and a rate-limited S3 sink (`s3_object_sink.hpp`) backed by libcurl SigV4. S3 uploads are tested against Moto only; AWS S3 is not verified against the real service. Local timestamped MoldUDP64 capture-file replay supports pacing and SIGUSR1 pause/resume; no venue endpoint is connected, and exchange recovery requests are only logged.

### Quick Start (Build, Test, Package)

```bash
# 1. Build md_runtime (Release, C++20)
mkdir -p build
# shellcheck disable=SC2046
c++ -std=c++20 -O3 -Wall -Wextra -Werror -Wshadow -Wconversion -Wpedantic -Icpp/include \
    cpp/src/md_runtime_main.cpp $(curl-config --libs) -o build/md_runtime

# 2. Verify version & exercise one-shot startup
./build/md_runtime --version
./build/md_runtime --oneshot --metrics

# 3. Run the 22 C++20 regression programs, runtime profiles, and repeated performance checks
python3 cpp/tests/run_regression_suite.py

# 4. Build the reproducible release tarball (md_platform-1.0.0-contract-v1.0.tar.gz)
python3 cpp/scripts/package_release.py --out-dir build/release
```

The runtime can archive segments to AWS S3 or a path-style S3-compatible endpoint
through libcurl SigV4. Enable `s3_enabled = true`, configure `s3_bucket`, `s3_region`,
and optionally `s3_endpoint_url`, then provide `AWS_ACCESS_KEY_ID`,
`AWS_SECRET_ACCESS_KEY`, and optionally `AWS_SESSION_TOKEN` through the environment.
Successful uploads are confirmed with a signed HEAD request and content-length check.
The built-in config keeps archival disabled and uses a non-production sentinel bucket.
The runtime reads versioned `MDREC1\r\n` timestamped captures; see the
[deployment runbook](cpp/docs/DEPLOYMENT_RUNTIME.md) for the record layout and
legacy capture behavior. `marketdata process-s3-segment` imports an MDSEG1
runtime object into DuckDB and Parquet, checks canonical event headers, writes
CSV/JSONL outputs, and verifies each processed object with S3 HEAD. The event
table is also available to the GUI. Python's CSV/Tiingo/FRED adapters remain
separate sources; Tiingo and FRED are not verified against their real services.
ITCH execution events alone aggregate into regular-session daily OHLCV bars;
book changes do not infer trades. Time-of-day captures require an explicit
`--session-date` for aggregation. Big-endian MDSEG1 support is tested with
synthetic fixtures only. The `recover-s3-prefix` command lists `.mdseg` objects
under a prefix, downloads and hashes each object, processes each uncheckpointed object, stores imported events,
aggregates bars, writes CSV/JSONL/Parquet exports back to S3, HEAD-checks their
sizes, and saves a local content-hash checkpoint. A matching checkpoint skips
aggregation and exports after the object has been downloaded and hashed; a changed
object with the same key raises an error. It does not
replay a venue feed or reconstruct live book state.

See [MDSEG1_FORMAT.md](cpp/docs/MDSEG1_FORMAT.md) for the archive wire layout.

Example local run (after setting the S3 environment credentials):

```bash
uv run marketdata --db build/marketdata.duckdb \
  --parquet-dir build/parquet process-s3-segment \
  --bucket md-archive --key segments/v1/run-id/segment_000000000001.mdseg \
  --session-date 2024-01-03 \
  --export-dir build/exports
```

If shutdown exceeds `force_exit_timeout_ms`, the process exits with code 6 and queued, unflushed data can be lost. The watchdog logs this risk immediately before exiting; it cannot report an exact record count because a blocked external sink does not expose its pending-data count.

To run the service in the foreground, start it separately; it keeps running until you send `SIGINT` or `SIGTERM`:

```bash
./build/md_runtime --config cpp/config/venue_equities.conf
```

### Documentation & Validation
- **Operational Runbook**: [`cpp/docs/DEPLOYMENT_RUNTIME.md`](cpp/docs/DEPLOYMENT_RUNTIME.md)
- **Frozen Interface Contracts (v1.0)**: [`cpp/docs/INTERFACE_CONTRACTS.md`](cpp/docs/INTERFACE_CONTRACTS.md)
- **Architecture Decision Records**: [`cpp/docs/ADR_HOTPATH_INVARIANTS.md`](cpp/docs/ADR_HOTPATH_INVARIANTS.md), [`cpp/docs/ADR_MILESTONE_A_RUNTIME.md`](cpp/docs/ADR_MILESTONE_A_RUNTIME.md)
- **Milestone A Report & Drill**: [`IMPLEMENTATION_REPORT.md`](IMPLEMENTATION_REPORT.md), [`validation/DRILL_REPORT.md`](validation/DRILL_REPORT.md), [`CHANGELOG.md`](CHANGELOG.md)

---

## Python Analytical Store (`marketdata`)

A local, single-machine market data store for equities and macroeconomic series built on Python 3.12, DuckDB, Parquet, Polars, and Pydantic. Tests cover selected as-of restatement, date-boundary, split-adjustment, and idempotence cases. FRED release timestamps use a heuristic fallback that has not been checked against provider vintage data; these tests do not establish provider-level point-in-time correctness.

FRED observations are fetched by real-time period so revisions are retained.
Rows previously ingested when the adapter requested initial-release-only
(`output_type=4`) data must be re-ingested to load later revisions.

### Live FRED/ALFRED point-in-time check

On 2026-12-15, GDP was ingested into a new empty DuckDB database using the
FRED adapter (`output_type=1`); 3,020 rows were loaded and 245 missing-value
issues were reported. For the 2023 Q1 observation (`2023-01-01`),
`as_of(2023-04-27T13:30:00Z)` returned **26,465.865** and
`as_of(2023-06-29T13:30:00Z)` returned **26,529.774**. Both values match the
corresponding April 27 and June 29, 2023 vintages from ALFRED's public GDP
archive CSV ([ALFRED GDP vintages](https://alfred.stlouisfed.org/series/downloaddata?seid=GDP)).
The ALFRED comparison confirms vintage dates and values; it does not verify
the exact intraday publication time. FRED's release-date mapping uses 13:30
UTC when a matching release date is available, so intraday availability still
needs a provider timestamp source.

## Historical Value at Risk

`marketdata var-backtest` computes a one-day historical VaR forecast and
realized breach series from aligned daily prices already in `prices_daily`.
It defaults to an equal-weight, long-only portfolio, a 95% confidence level,
a 252-session lookback, and a $100,000 portfolio value. Supplied weights are
normalized to sum to one. Prices use `adj_close` when populated and otherwise
`close`; the portfolio is rebalanced to its weights each session. The VaR
quantile uses trailing daily losses (gains contribute zero loss), with linear
interpolation. A breach is a realized loss strictly greater than that day's
forecast. This first version uses the store's current price rows; historical
vendor corrections can change a rerun, and the backtest is not point-in-time
with respect to price revisions.

```bash
uv run marketdata --db data/marketdata.duckdb var-backtest \
  --security-ids AAPL,MSFT,NVDA --confidence 0.95 --lookback 252 \
  --portfolio-value 100000

# Optional weights; one --weight per security, normalized by the command
uv run marketdata --db data/marketdata.duckdb var-backtest \
  --security-ids AAPL,MSFT --weight AAPL=0.6 --weight MSFT=0.4
```

The command prints the observation-level forecasts and a summary with the
number and rate of breaches. It requires at least `lookback + 2` dates on which
all requested securities have prices.

## Why Polars

This project uses **Polars** instead of pandas for data transformations because it provides strict column types/schemas, avoids implicit index alignment bugs, and interoperates with DuckDB and Parquet via Apache Arrow. (`pandas_market_calendars` outputs are converted directly to Python `date` sets.)

## Setup

```bash
uv sync --python 3.12 --extra dev
```

Set API keys via environment variables when using live HTTP adapters. HTTP failure messages omit request URLs to avoid exposing credentials:

```bash
export TIINGO_API_KEY="your-tiingo-key"
export FRED_API_KEY="your-fred-key"
```

Live-provider smoke tests are opt-in and use only credentials already exported in the environment: run `uv run pytest -m integration`. Without `TIINGO_API_KEY` or `FRED_API_KEY`, the corresponding test is skipped. The default test run never makes these provider calls.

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

### Simple Desktop GUI

Launch the local desktop app with:

```bash
uv run marketdata-gui
```

The **Input** section imports a CSV into the selected canonical table. The
**Output** section previews stored rows, filters by a security or series ID,
and copies or saves the result as JSONL or CSV. JSONL keeps one record per line
with ISO-formatted dates and nulls represented as JSON `null`, which is
convenient for passing rows into another model. The app uses the same local
DuckDB and CSV adapter as the CLI; no separate server or credentials are needed
for local CSV input. The selected Python installation must include Tkinter.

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
3. **Heuristic FRED release timestamps**: When FRED `/release/dates` provides dates, observations are matched to the earliest date on or after `observation_date` (at `13:30:00Z`). Otherwise `realtime_start` (or `observation_date`) at `23:59:59Z` is used. These fallback rules are tested as implemented but are not verified against actual FRED vintage availability; they can still create lookahead risk.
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
