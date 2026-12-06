"""CLI entrypoint for ``marketdata`` (init, ingest, validate)."""

from __future__ import annotations

import argparse
from collections.abc import Sequence
from datetime import date
from pathlib import Path

from marketdata.adapters import CsvAdapter, FredAdapter, TiingoAdapter
from marketdata.config import MarketDataConfig
from marketdata.ingest import ingest_result
from marketdata.quality import run_quality_checks
from marketdata.store import MarketDataStore


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="marketdata", description="Local market data CLI")
    parser.add_argument("--db", type=Path, default=None, help="Path to DuckDB database file")
    parser.add_argument(
        "--parquet-dir", type=Path, default=None, help="Directory for Parquet cache"
    )

    sub = parser.add_subparsers(dest="command", required=True)

    sub.add_parser("init", help="Initialize DuckDB schema")

    ingest_p = sub.add_parser("ingest", help="Ingest data from a source adapter")
    ingest_p.add_argument(
        "--source",
        required=True,
        choices=["csv", "tiingo", "fred"],
        help="Source adapter name",
    )
    ingest_p.add_argument("--file", type=Path, default=None, help="CSV file path (for csv)")
    ingest_p.add_argument(
        "--table", default="prices_daily", help="Target table for csv (default: prices_daily)"
    )
    ingest_p.add_argument("--tickers", default=None, help="Comma-separated tickers (for tiingo)")
    ingest_p.add_argument("--series", default=None, help="Comma-separated series IDs (for fred)")
    ingest_p.add_argument("--start", default=None, help="Start date YYYY-MM-DD")
    ingest_p.add_argument("--end", default=None, help="End date YYYY-MM-DD")

    val_p = sub.add_parser("validate", help="Run quality checks against the store")
    val_p.add_argument(
        "--strict",
        action="store_true",
        help="Exit with code 1 if any quality issues are found",
    )
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(list(argv) if argv is not None else None)

    config = MarketDataConfig()
    if args.db is not None:
        config.db_path = args.db
    if args.parquet_dir is not None:
        config.parquet_dir = args.parquet_dir

    with MarketDataStore(config=config) as store:
        if args.command == "init":
            store.init_schema()
            print(f"Initialized database at {store.db_path}")
            return 0

        if args.command == "ingest":
            store.init_schema()
            if args.source == "csv":
                if args.file is None:
                    parser.error("--file is required when --source csv")
                result = CsvAdapter().fetch(args.file, table_name=args.table)
                partition = args.file.stem
            elif args.source == "tiingo":
                if not args.tickers or not args.start or not args.end:
                    parser.error("--tickers, --start, and --end are required for --source tiingo")
                tickers = [t.strip() for t in args.tickers.split(",") if t.strip()]
                result = TiingoAdapter(config).fetch(
                    tickers,
                    start_date=date.fromisoformat(args.start),
                    end_date=date.fromisoformat(args.end),
                )
                partition = f"{args.start}_{args.end}"
            elif args.source == "fred":
                if not args.series:
                    parser.error("--series is required for --source fred")
                series_ids = [s.strip() for s in args.series.split(",") if s.strip()]
                start_d = date.fromisoformat(args.start) if args.start else None
                end_d = date.fromisoformat(args.end) if args.end else None
                result = FredAdapter(config).fetch(
                    series_ids,
                    observation_start=start_d,
                    observation_end=end_d,
                )
                partition = "_".join(series_ids)
            else:
                parser.error(f"Unsupported source: {args.source}")
                return 2

            summary = ingest_result(
                store,
                result,
                parquet_dir=config.parquet_dir,
                partition=partition,
            )
            print(
                f"Ingested {summary.rows_upserted} rows into {summary.table_name} "
                f"({summary.issues_logged} issues logged)"
            )
            return 0

        if args.command == "validate":
            issues = run_quality_checks(store, log_to_store=True)
            print(f"Validation complete: {len(issues)} issue(s) found")
            for issue in issues:
                print(f"  [{issue.rule_name}] {issue.offending_key}: {issue.reason}")
            if args.strict and issues:
                return 1
            return 0

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
