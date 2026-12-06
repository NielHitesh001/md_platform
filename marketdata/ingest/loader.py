"""Idempotent loaders that call adapters, cache to Parquet, and write to DuckDB."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

import polars as pl

from marketdata.adapters.base import AdapterResult, QualityIssue
from marketdata.store.duckdb_store import MarketDataStore
from marketdata.store.parquet_cache import cache_path_for, write_parquet


@dataclass(frozen=True)
class IngestSummary:
    """Result summary of an ingestion run."""

    table_name: str
    rows_upserted: int
    issues_logged: int
    parquet_path: Path | None


def issues_to_df(issues: list[QualityIssue], logged_at: datetime | None = None) -> pl.DataFrame:
    """Convert QualityIssue objects into a DataFrame matching ``quality_log``."""
    ts = logged_at or datetime.now(UTC)
    if not issues:
        return pl.DataFrame(
            schema={
                "table_name": pl.Utf8,
                "rule_name": pl.Utf8,
                "offending_key": pl.Utf8,
                "reason": pl.Utf8,
                "logged_at": pl.Datetime("us", "UTC"),
            }
        )
    return pl.DataFrame(
        {
            "table_name": [i.table_name for i in issues],
            "rule_name": [i.rule_name for i in issues],
            "offending_key": [i.offending_key for i in issues],
            "reason": [i.reason for i in issues],
            "logged_at": [ts] * len(issues),
        }
    )


def ingest_result(
    store: MarketDataStore,
    result: AdapterResult,
    *,
    parquet_dir: Path | None = None,
    partition: str = "latest",
) -> IngestSummary:
    """Persist an AdapterResult to Parquet cache and DuckDB idempotently."""
    target_parquet_dir = parquet_dir or store.config.parquet_dir
    parquet_path: Path | None = None
    if not result.data.is_empty():
        parquet_path = cache_path_for(
            target_parquet_dir,
            result.source,
            result.table_name,
            partition,
        )
        write_parquet(result.data, parquet_path)

    issues_logged = 0
    if result.report.issues:
        issues_df = issues_to_df(result.report.issues)
        issues_logged = store.log_quality_batch(issues_df)

    rows_upserted = store.upsert_df(
        result.table_name,
        result.data,
        result.key_columns,
    )
    return IngestSummary(
        table_name=result.table_name,
        rows_upserted=rows_upserted,
        issues_logged=issues_logged,
        parquet_path=parquet_path,
    )
