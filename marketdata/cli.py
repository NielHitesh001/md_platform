"""CLI entrypoint for ``marketdata`` (init, ingest, validate)."""

from __future__ import annotations

import argparse
import json
from collections.abc import Sequence
from datetime import date, datetime
from pathlib import Path, PurePosixPath
from typing import Any

import boto3
import polars as pl

from marketdata.adapters import (
    CsvAdapter,
    FredAdapter,
    SecEdgarFundamentalsAdapter,
    SecSecurityMasterAdapter,
    TiingoAdapter,
)
from marketdata.adapters.cpp_segment_adapter import CppSegmentAdapter
from marketdata.aggregation import AggregationConfig, aggregate_execution_events
from marketdata.config import MarketDataConfig
from marketdata.ingest import ingest_result, issues_to_df
from marketdata.quality import run_quality_checks
from marketdata.store import MarketDataStore, cache_path_for, write_parquet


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
        choices=["csv", "tiingo", "fred", "sec"],
        help="Source adapter name",
    )
    ingest_p.add_argument("--file", type=Path, default=None, help="CSV file path (for csv)")
    ingest_p.add_argument(
        "--table", default="prices_daily", help="Target table for csv (default: prices_daily)"
    )
    ingest_p.add_argument("--tickers", default=None, help="Comma-separated tickers (for tiingo)")
    ingest_p.add_argument("--series", default=None, help="Comma-separated series IDs (for fred)")
    ingest_p.add_argument(
        "--metrics",
        default=None,
        help="SEC mappings metric=taxonomy:tag[:unit], comma-separated (for sec)",
    )
    ingest_p.add_argument("--start", default=None, help="Start date YYYY-MM-DD")
    ingest_p.add_argument("--end", default=None, help="End date YYYY-MM-DD")

    val_p = sub.add_parser("validate", help="Run quality checks against the store")
    val_p.add_argument(
        "--strict",
        action="store_true",
        help="Exit with code 1 if any quality issues are found",
    )

    compact_p = sub.add_parser(
        "compact-parquet", help="Export prices_daily as year-partitioned Parquet"
    )
    compact_p.add_argument(
        "--output-dir",
        type=Path,
        default=None,
        help="New destination directory (defaults to <parquet-dir>/compacted/prices_daily)",
    )

    sub.add_parser(
        "resolve-securities",
        help="Refresh the SEC ticker/exchange/CIK master and close delisted mappings",
    )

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
                exchange_map = dict(
                    store.query_pl("SELECT security_id, exchange FROM securities").iter_rows()
                )
                result = CsvAdapter(config).fetch(
                    args.file, table_name=args.table, exchange_map=exchange_map
                )
                partition = args.file.stem
            elif args.source == "tiingo":
                if not args.tickers or not args.start or not args.end:
                    parser.error("--tickers, --start, and --end are required for --source tiingo")
                tickers = [t.strip().upper() for t in args.tickers.split(",") if t.strip()]
                securities = store.query_pl(
                    "SELECT security_id, ticker, exchange FROM securities WHERE valid_to IS NULL"
                )
                duplicate_tickers = (
                    securities.group_by("ticker").len().filter(pl.col("len") > 1)
                )
                if not duplicate_tickers.is_empty():
                    parser.error(
                        "security master has ambiguous tickers; provide distinct listings: "
                        f"{duplicate_tickers['ticker'].to_list()}"
                    )
                security_id_map = dict(
                    securities.select("ticker", "security_id").iter_rows()
                )
                exchange_map = dict(
                    securities.select("security_id", "exchange").iter_rows()
                )
                result = TiingoAdapter(config).fetch(
                    tickers,
                    start_date=date.fromisoformat(args.start),
                    end_date=date.fromisoformat(args.end),
                    security_id_map=security_id_map,
                    exchange_map=exchange_map,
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
            elif args.source == "sec":
                if not args.tickers or not args.metrics:
                    parser.error("--tickers and --metrics are required for --source sec")
                tickers = [
                    ticker.strip().upper()
                    for ticker in args.tickers.split(",")
                    if ticker.strip()
                ]
                metric_concepts: dict[str, str] = {}
                for item in args.metrics.split(","):
                    metric, separator, concept = item.partition("=")
                    if not separator or not metric.strip() or not concept.strip():
                        parser.error("--metrics entries must use metric=taxonomy:tag[:unit]")
                    metric_concepts[metric.strip()] = concept.strip()

                directory = SecSecurityMasterAdapter(config).fetch(tickers=tickers)
                found_tickers = set(directory.data["ticker"].to_list())
                missing = sorted(set(tickers) - found_tickers)
                if missing:
                    parser.error(f"SEC company directory did not resolve ticker(s): {missing}")
                duplicates = (
                    directory.data.group_by("ticker").len().filter(pl.col("len") > 1)
                )
                if not duplicates.is_empty():
                    parser.error(
                        "SEC company directory returned ambiguous ticker(s): "
                        f"{duplicates['ticker'].to_list()}"
                    )
                master_count = store.upsert_security_master_snapshot(
                    directory.data, close_missing=False
                )
                master_path = cache_path_for(
                    config.parquet_dir, directory.source, directory.table_name, "sec-current"
                )
                write_parquet(directory.data, master_path)
                if directory.report.issues:
                    store.log_quality_batch(issues_to_df(directory.report.issues))
                sec_mapping = {
                    row["security_id"]: row["security_id"].split(":", 1)[0][3:]
                    for row in directory.data.iter_rows(named=True)
                }
                result = SecEdgarFundamentalsAdapter(config).fetch(
                    sec_mapping,
                    metric_concepts,
                    period_start=date.fromisoformat(args.start) if args.start else None,
                    period_end=date.fromisoformat(args.end) if args.end else None,
                )
                partition = f"{args.start or 'all'}_{args.end or 'latest'}"
                fundamentals_summary = ingest_result(
                    store,
                    result,
                    parquet_dir=config.parquet_dir,
                    partition=partition,
                )
                print(
                    f"Resolved {master_count} securities; ingested "
                    f"{fundamentals_summary.rows_upserted} SEC fundamentals rows "
                    f"({len(directory.report.issues) + fundamentals_summary.issues_logged} "
                    "issues logged)"
                )
                return 0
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

        if args.command == "compact-parquet":
            store.init_schema()
            output_dir = args.output_dir or config.parquet_dir / "compacted" / "prices_daily"
            result_dir = store.compact_prices_daily(output_dir)
            print(f"Compacted prices_daily into year partitions at {result_dir}")
            return 0

        if args.command == "resolve-securities":
            store.init_schema()
            directory = SecSecurityMasterAdapter(config).fetch()
            resolved = store.upsert_security_master_snapshot(directory.data, close_missing=True)
            master_path = cache_path_for(
                config.parquet_dir, directory.source, directory.table_name, "sec-current"
            )
            write_parquet(directory.data, master_path)
            if directory.report.issues:
                store.log_quality_batch(issues_to_df(directory.report.issues))
            print(
                f"SEC security master refreshed: {resolved} current listings, "
                f"{len(directory.report.issues)} issue(s)"
            )
            return 1 if directory.data.is_empty() else 0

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
