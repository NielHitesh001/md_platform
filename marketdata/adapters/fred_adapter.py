"""FRED macroeconomic series adapter with release timestamps."""

from __future__ import annotations

import time
from collections.abc import Callable, Sequence
from datetime import UTC, date, datetime
from datetime import time as dt_time
from typing import Any

import httpx
import polars as pl

from marketdata.adapters.base import AdapterResult, BaseAdapter, QualityIssue, ValidationReport
from marketdata.adapters.http import get_with_retry
from marketdata.config import MarketDataConfig

MACRO_SCHEMA: dict[str, pl.DataType] = {
    "series_id": pl.Utf8,
    "observation_date": pl.Date,
    "value": pl.Float64,
    "released_at": pl.Datetime("us", "UTC"),
    "source": pl.Utf8,
}


def _vintage_end_of_day(raw_date: str) -> datetime:
    """Conservatively model a vintage as available only after its date ends."""
    vintage = date.fromisoformat(raw_date)
    return datetime.combine(vintage, dt_time(23, 59, 59), tzinfo=UTC)


class FredAdapter(BaseAdapter):
    """Fetches macro series observations and release timestamps from FRED."""

    source_name = "fred"

    def __init__(
        self,
        config: MarketDataConfig | None = None,
        *,
        client: httpx.Client | None = None,
        sleep_fn: Callable[[float], None] = time.sleep,
    ) -> None:
        self.config = config or MarketDataConfig()
        self._client = client
        self._sleep_fn = sleep_fn

    def fetch(
        self,
        series_ids: Sequence[str],
        *,
        observation_start: date | None = None,
        observation_end: date | None = None,
    ) -> AdapterResult:
        """Fetch macro observations for ``series_ids`` into canonical ``macro_series``."""
        if self.config.fred_api_key is None:
            raise ValueError("FRED_API_KEY environment variable is required")

        api_key = self.config.fred_api_key.get_secret_value()
        rows: list[dict[str, Any]] = []
        issues: list[QualityIssue] = []
        rows_read = 0

        owns_client = self._client is None
        client = self._client or httpx.Client(timeout=30.0)
        try:
            for series_id in series_ids:
                params: dict[str, Any] = {
                    "series_id": series_id,
                    "api_key": api_key,
                    "file_type": "json",
                    # FRED output type 4 returns each observation's initial release vintage.
                    "output_type": 4,
                    # Avoid FRED's default as-of-today date, which can have no vintage.
                    "realtime_start": "1776-07-04",
                    "realtime_end": "9999-12-31",
                }
                if observation_start is not None:
                    params["observation_start"] = observation_start.isoformat()
                if observation_end is not None:
                    params["observation_end"] = observation_end.isoformat()

                obs_resp = get_with_retry(
                    client,
                    f"{self.config.fred_base_url}/series/observations",
                    params=params,
                    max_retries=self.config.max_retries,
                    backoff_base_seconds=self.config.backoff_base_seconds,
                    sleep_fn=self._sleep_fn,
                )
                observations = obs_resp.json().get("observations", [])

                for obs in observations:
                    rows_read += 1
                    obs_date_str = str(obs.get("date", ""))
                    val_str = str(obs.get("value", "")).strip()
                    if val_str in ("", "."):
                        issues.append(
                            QualityIssue(
                                table_name="macro_series",
                                rule_name="fred_missing_value",
                                offending_key=f"{series_id}|{obs_date_str}",
                                reason=f"missing FRED value '{val_str}'",
                            )
                        )
                        continue
                    try:
                        obs_date = date.fromisoformat(obs_date_str)
                        value = float(val_str)
                        vintage_date = obs.get("realtime_start")
                        if not vintage_date:
                            issues.append(
                                QualityIssue(
                                    table_name="macro_series",
                                    rule_name="fred_missing_vintage_date",
                                    offending_key=f"{series_id}|{obs_date_str}",
                                    reason="FRED initial-release response omitted realtime_start",
                                )
                            )
                            continue
                        released_at = _vintage_end_of_day(str(vintage_date))
                        rows.append(
                            {
                                "series_id": series_id,
                                "observation_date": obs_date,
                                "value": value,
                                "released_at": released_at,
                                "source": self.source_name,
                            }
                        )
                    except (TypeError, ValueError) as exc:
                        issues.append(
                            QualityIssue(
                                table_name="macro_series",
                                rule_name="fred_row_parse",
                                offending_key=f"{series_id}|{obs_date_str}",
                                reason=str(exc),
                            )
                        )
        finally:
            if owns_client:
                client.close()

        df = pl.DataFrame(rows, schema=MACRO_SCHEMA) if rows else pl.DataFrame(schema=MACRO_SCHEMA)
        return AdapterResult(
            table_name="macro_series",
            key_columns=("series_id", "observation_date", "released_at"),
            data=df,
            source=self.source_name,
            report=ValidationReport(
                rows_read=rows_read,
                rows_valid=len(rows),
                rows_invalid=len(issues),
                issues=issues,
            ),
        )
