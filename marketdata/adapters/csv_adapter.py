"""CSV importer adapter with documented column formats and validation reporting."""

from __future__ import annotations

import csv
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

import polars as pl

from marketdata.adapters.base import AdapterResult, BaseAdapter, QualityIssue, ValidationReport
from marketdata.config import MarketDataConfig
from marketdata.exchange_calendars import session_close_utc

CSV_TABLE_SPECS: dict[str, dict[str, Any]] = {
    "prices_daily": {
        "required": ("security_id", "date", "open", "high", "low", "close", "volume"),
        "key_columns": ("security_id", "date"),
        "schema": {
            "security_id": pl.Utf8,
            "date": pl.Date,
            "open": pl.Float64,
            "high": pl.Float64,
            "low": pl.Float64,
            "close": pl.Float64,
            "volume": pl.Float64,
            "adj_close": pl.Float64,
            "source": pl.Utf8,
            "ingested_at": pl.Datetime("us", "UTC"),
            "session_close": pl.Datetime("us", "UTC"),
        },
    },
    "macro_series": {
        "required": ("series_id", "observation_date", "value", "released_at"),
        "key_columns": ("series_id", "observation_date", "released_at"),
        "schema": {
            "series_id": pl.Utf8,
            "observation_date": pl.Date,
            "value": pl.Float64,
            "released_at": pl.Datetime("us", "UTC"),
            "source": pl.Utf8,
        },
    },
    "fundamentals": {
        "required": ("security_id", "period_end", "metric", "value", "filed_at"),
        "key_columns": ("security_id", "period_end", "metric", "filed_at"),
        "schema": {
            "security_id": pl.Utf8,
            "period_end": pl.Date,
            "metric": pl.Utf8,
            "value": pl.Float64,
            "filed_at": pl.Datetime("us", "UTC"),
            "source": pl.Utf8,
        },
    },
    "corporate_actions": {
        "required": ("security_id", "action_type", "ex_date", "value"),
        "key_columns": ("security_id", "action_type", "ex_date"),
        "schema": {
            "security_id": pl.Utf8,
            "action_type": pl.Utf8,
            "ex_date": pl.Date,
            "value": pl.Float64,
            "source": pl.Utf8,
        },
    },
}


def _parse_date(val: str) -> date:
    return date.fromisoformat(val.strip())


def _parse_utc_dt(val: str) -> datetime:
    dt = datetime.fromisoformat(val.strip().replace("Z", "+00:00"))
    if dt.tzinfo is None:
        return dt.replace(tzinfo=UTC)
    return dt.astimezone(UTC)


def _parse_float(val: str) -> float:
    return float(val.strip())


class CsvAdapter(BaseAdapter):
    """Imports CSV files in documented canonical column formats."""

    source_name = "csv"

    def __init__(self, config: MarketDataConfig | None = None) -> None:
        self.config = config or MarketDataConfig()

    def fetch(
        self,
        csv_path: Path | str,
        *,
        table_name: str = "prices_daily",
        source_label: str | None = None,
        ingested_at: datetime | None = None,
        exchange_map: dict[str, str] | None = None,
    ) -> AdapterResult:
        """Read and validate a CSV file, returning canonical rows and a validation report."""
        if table_name not in CSV_TABLE_SPECS:
            raise ValueError(f"Unsupported CSV table: {table_name}")

        path = Path(csv_path)
        spec = CSV_TABLE_SPECS[table_name]
        required_cols: tuple[str, ...] = spec["required"]
        key_cols: tuple[str, ...] = spec["key_columns"]
        schema: dict[str, pl.DataType] = spec["schema"]
        source = source_label or self.source_name
        now_utc = (
            ingested_at.astimezone(UTC)
            if ingested_at is not None and ingested_at.tzinfo is not None
            else ingested_at.replace(tzinfo=UTC)
            if ingested_at is not None
            else None
        )

        with path.open("r", encoding="utf-8", newline="") as f:
            reader = csv.DictReader(f)
            if reader.fieldnames is None:
                raise ValueError(f"CSV file {path} has no header row")
            missing = [c for c in required_cols if c not in reader.fieldnames]
            if missing:
                raise ValueError(f"CSV file {path} missing required columns: {missing}")

            valid_rows: list[dict[str, Any]] = []
            issues: list[QualityIssue] = []
            rows_read = 0

            for idx, raw in enumerate(reader, start=2):
                rows_read += 1
                try:
                    parsed = self._parse_row(
                        table_name, raw, source, now_utc, exchange_map=exchange_map
                    )
                    valid_rows.append(parsed)
                except ValueError as exc:
                    key_parts = [str(raw.get(k, "")).strip() or f"row:{idx}" for k in key_cols]
                    issues.append(
                        QualityIssue(
                            table_name=table_name,
                            rule_name="csv_row_parse",
                            offending_key="|".join(key_parts),
                            reason=f"line {idx}: {exc}",
                        )
                    )

        df = (
            pl.DataFrame(valid_rows, schema=schema)
            if valid_rows
            else pl.DataFrame(schema=schema)
        )
        report = ValidationReport(
            rows_read=rows_read,
            rows_valid=len(valid_rows),
            rows_invalid=len(issues),
            issues=issues,
        )
        return AdapterResult(
            table_name=table_name,
            key_columns=key_cols,
            data=df,
            source=source,
            report=report,
        )

    def _parse_row(
        self,
        table_name: str,
        raw: dict[str, str | None],
        default_source: str,
        ingested_at: datetime | None,
        *,
        exchange_map: dict[str, str] | None = None,
    ) -> dict[str, Any]:
        def req(col: str) -> str:
            val = raw.get(col)
            if val is None or not val.strip():
                raise ValueError(f"missing required value for '{col}'")
            return val.strip()

        row_source = (raw.get("source") or "").strip() or default_source

        if table_name == "prices_daily":
            adj_raw = (raw.get("adj_close") or "").strip()
            bar_date = _parse_date(req("date"))
            security_id = req("security_id")
            close_at = session_close_utc(
                (exchange_map or {}).get(security_id, self.config.default_exchange),
                bar_date,
            )
            available_at = ingested_at or close_at
            return {
                "security_id": security_id,
                "date": bar_date,
                "open": _parse_float(req("open")),
                "high": _parse_float(req("high")),
                "low": _parse_float(req("low")),
                "close": _parse_float(req("close")),
                "volume": _parse_float(req("volume")),
                "adj_close": _parse_float(adj_raw) if adj_raw else None,
                "source": row_source,
                "ingested_at": available_at,
                "session_close": close_at,
            }
        if table_name == "macro_series":
            return {
                "series_id": req("series_id"),
                "observation_date": _parse_date(req("observation_date")),
                "value": _parse_float(req("value")),
                "released_at": _parse_utc_dt(req("released_at")),
                "source": row_source,
            }
        if table_name == "fundamentals":
            return {
                "security_id": req("security_id"),
                "period_end": _parse_date(req("period_end")),
                "metric": req("metric"),
                "value": _parse_float(req("value")),
                "filed_at": _parse_utc_dt(req("filed_at")),
                "source": row_source,
            }
        if table_name == "corporate_actions":
            action_type = req("action_type")
            if action_type not in ("split", "dividend", "merger"):
                raise ValueError(f"invalid action_type '{action_type}'")
            return {
                "security_id": req("security_id"),
                "action_type": action_type,
                "ex_date": _parse_date(req("ex_date")),
                "value": _parse_float(req("value")),
                "source": row_source,
            }
        raise ValueError(f"Unsupported CSV table: {table_name}")
