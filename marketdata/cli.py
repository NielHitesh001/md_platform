"""CLI entrypoint for ``marketdata`` (init, ingest, validate)."""

from __future__ import annotations

import argparse
import json
from collections.abc import Sequence
from datetime import date, datetime
from pathlib import Path, PurePosixPath
from typing import Any

import boto3

from marketdata.adapters import CsvAdapter, FredAdapter, TiingoAdapter
from marketdata.adapters.cpp_segment_adapter import CppSegmentAdapter
from marketdata.aggregation import AggregationConfig, aggregate_execution_events
from marketdata.config import MarketDataConfig
from marketdata.ingest import ingest_result
from marketdata.quality import run_quality_checks
from marketdata.risk import historical_var_backtest, summarize_var_backtest
from marketdata.store import MarketDataStore


def _process_s3_segment(
    store: MarketDataStore,
    config: MarketDataConfig,
    s3: Any,
    *,
    bucket: str,
    key: str,
    export_dir: Path,
    archive_prefix: str,
    venue_id: int,
    calendar: str,
    timezone: str,
    timestamp_mode: str,
    session_open: str | None,
    session_close: str | None,
    as_of: datetime | None,
    session_date: date | None = None,
) -> int:
    result = CppSegmentAdapter().fetch(s3, bucket, key)
    digest = str(result.metadata["segment_sha256"])
    checkpoint = store.get_recovery_checkpoint(key)
    if checkpoint is not None:
        if checkpoint["segment_sha256"] != digest:
            raise ValueError(f"immutable S3 segment changed after checkpoint: {key}")
        print(f"Recovery checkpoint already complete: s3://{bucket}/{key}")
        return 0

    summary = ingest_result(store, result, parquet_dir=config.parquet_dir, partition=Path(key).name)
    events = store.query_pl("SELECT * FROM marketdata_events")
    aggregated = aggregate_execution_events(
        events,
        AggregationConfig(
            venue_id=venue_id,
            calendar=calendar,
            timezone=timezone,
            timestamp_mode=timestamp_mode,
            session_date=session_date,
            session_open=session_open,
            session_close=session_close,
            as_of=as_of,
        ),
    )
    bars_summary = ingest_result(
        store,
        aggregated,
        parquet_dir=config.parquet_dir,
        partition="historical-backfill",
    )
    issues = run_quality_checks(store, log_to_store=True)
    rows = store.query_pl("SELECT * FROM prices_daily_aggregated ORDER BY date, security_id")
    export_dir.mkdir(parents=True, exist_ok=True)
    stem = PurePosixPath(key).name.removesuffix(".mdseg")
    csv_path = export_dir / f"{stem}.csv"
    jsonl_path = export_dir / f"{stem}.jsonl"
    parquet_path = export_dir / f"{stem}.parquet"
    rows.write_csv(csv_path)
    rows.write_parquet(parquet_path)
    jsonl = "\n".join(
        json.dumps(
            {
                name: value.isoformat() if hasattr(value, "isoformat") else value
                for name, value in record.items()
            },
            ensure_ascii=False,
            allow_nan=False,
            separators=(",", ":"),
        )
        for record in rows.to_dicts()
    )
    jsonl_path.write_text(jsonl + ("\n" if jsonl else ""), encoding="utf-8")
    prefix = archive_prefix.strip("/")
    source_stem = key.removesuffix(".mdseg")
    for path in (csv_path, jsonl_path, parquet_path):
        output_key = f"{prefix}/{source_stem}{path.suffix}"
        s3.upload_file(str(path), bucket, output_key)
        stored_size = s3.head_object(Bucket=bucket, Key=output_key)["ContentLength"]
        if stored_size != path.stat().st_size:
            raise RuntimeError(f"S3 output verification failed for {output_key}")

    last_venue_seq = str(result.metadata["last_venue_seq"])
    event_count = int(result.metadata["segment_event_count"])
    store.save_recovery_checkpoint(
        key,
        last_event_index=event_count - 1,
        events_processed=event_count,
        last_venue_seq=last_venue_seq,
        segment_sha256=digest,
    )
    print(
        f"Processed {summary.rows_upserted} event(s), aggregated "
        f"{bars_summary.rows_upserted} daily bar(s) from s3://{bucket}/{key}; "
        f"quality_issues={len(issues)} exports=CSV,JSONL,Parquet "
        f"archived_to={bucket}/{prefix}/ checkpoint={last_venue_seq}"
    )
    return 1 if issues else 0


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

    var_p = sub.add_parser(
        "var-backtest", help="Backtest one-day historical VaR over daily prices"
    )
    var_p.add_argument(
        "--security-ids",
        required=True,
        help="Comma-separated security IDs already present in prices_daily",
    )
    var_p.add_argument("--confidence", type=float, default=0.95)
    var_p.add_argument("--lookback", type=int, default=252)
    var_p.add_argument("--portfolio-value", type=float, default=100_000.0)
    var_p.add_argument(
        "--weight",
        action="append",
        default=None,
        metavar="SECURITY_ID=WEIGHT",
        help="Long-only portfolio weight; repeat once per security (normalized to sum to 1)",
    )
    var_p.add_argument("--start", type=date.fromisoformat, default=None)
    var_p.add_argument("--end", type=date.fromisoformat, default=None)

    def add_s3_segment_options(command: argparse.ArgumentParser, *, one_key: bool) -> None:
        command.add_argument("--bucket", required=True)
        command.add_argument("--key" if one_key else "--prefix", required=True)
        command.add_argument("--region", default="us-east-1")
        command.add_argument("--endpoint-url", default=None, help="S3-compatible endpoint")
        command.add_argument("--export-dir", type=Path, required=True)
        command.add_argument("--archive-prefix", default="processed")
        command.add_argument("--venue-id", type=int, default=1)
        command.add_argument("--calendar", default="XNYS")
        command.add_argument("--timezone", default="America/New_York")
        command.add_argument(
            "--timestamp-mode",
            choices=("exchange_time_of_day_ns", "epoch_ns"),
            default="exchange_time_of_day_ns",
        )
        command.add_argument("--session-open", default=None)
        command.add_argument("--session-close", default=None)
        command.add_argument(
            "--session-date",
            type=date.fromisoformat,
            default=None,
            help="Exchange session date for time-of-day captures (required for replay aggregation)",
        )
        command.add_argument("--as-of", default=None)

    segment_p = sub.add_parser(
        "process-s3-segment", help="Import, aggregate, validate and checkpoint one MDSEG1 object"
    )
    add_s3_segment_options(segment_p, one_key=True)

    recovery_p = sub.add_parser(
        "recover-s3-prefix", help="Resume idempotent processing of MDSEG1 objects under a prefix"
    )
    add_s3_segment_options(recovery_p, one_key=False)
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

        if args.command == "var-backtest":
            security_ids = [value.strip() for value in args.security_ids.split(",")]
            weights = None
            if args.weight:
                weights = {}
                for item in args.weight:
                    if "=" not in item:
                        parser.error("--weight must use SECURITY_ID=WEIGHT")
                    security_id, raw_weight = item.split("=", 1)
                    security_id = security_id.strip()
                    if not security_id or security_id in weights:
                        parser.error("--weight security IDs must be non-empty and unique")
                    try:
                        weights[security_id] = float(raw_weight)
                    except ValueError:
                        parser.error("--weight values must be numbers")
            backtest = historical_var_backtest(
                store,
                security_ids,
                confidence_level=args.confidence,
                lookback=args.lookback,
                portfolio_value=args.portfolio_value,
                weights=weights,
                start_date=args.start,
                end_date=args.end,
            )
            print(summarize_var_backtest(backtest))
            print("Backtest observations:")
            print(backtest)
            return 0

        if args.command in {"process-s3-segment", "recover-s3-prefix"}:
            store.init_schema()
            s3 = boto3.client("s3", region_name=args.region, endpoint_url=args.endpoint_url)
            as_of = (
                datetime.fromisoformat(args.as_of.replace("Z", "+00:00")) if args.as_of else None
            )
            common = {
                "store": store,
                "config": config,
                "s3": s3,
                "bucket": args.bucket,
                "export_dir": args.export_dir,
                "archive_prefix": args.archive_prefix,
                "venue_id": args.venue_id,
                "calendar": args.calendar,
                "timezone": args.timezone,
                "timestamp_mode": args.timestamp_mode,
                "session_open": args.session_open,
                "session_close": args.session_close,
                "session_date": args.session_date,
                "as_of": as_of,
            }
            if args.command == "process-s3-segment":
                return _process_s3_segment(**common, key=args.key)

            paginator = s3.get_paginator("list_objects_v2")
            keys = sorted(
                item["Key"]
                for page in paginator.paginate(Bucket=args.bucket, Prefix=args.prefix)
                for item in page.get("Contents", [])
                if item["Key"].endswith(".mdseg")
            )
            for key in keys:
                status = _process_s3_segment(**common, key=key)
                if status != 0:
                    return status
            print(f"Recovery scan complete: {len(keys)} segment(s) examined")
            return 0

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
