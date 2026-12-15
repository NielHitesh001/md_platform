"""FRED macroeconomic series adapter with release timestamps."""

from __future__ import annotations

import time
from collections.abc import Callable, Sequence
from datetime import UTC, date, datetime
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
    "release_timing_unknown": pl.Boolean,
}
FRED_OBSERVATION_PAGE_SIZE = 100_000


def _parse_release_ts(raw_ts: str) -> datetime:
    dt = datetime.fromisoformat(raw_ts.strip().replace("Z", "+00:00"))
    if dt.tzinfo is None:
        return dt.replace(tzinfo=UTC)
    return dt.astimezone(UTC)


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

    def _fetch_release_dates(
        self,
        client: httpx.Client,
        series_id: str,
        api_key: str,
    ) -> list[datetime]:
        """Fetch release timestamps for ``series_id`` if provided by FRED."""
        rel_resp = get_with_retry(
            client,
            f"{self.config.fred_base_url}/series/release",
            params={"series_id": series_id, "api_key": api_key, "file_type": "json"},
            max_retries=self.config.max_retries,
            backoff_base_seconds=self.config.backoff_base_seconds,
            sleep_fn=self._sleep_fn,
        )
        releases = rel_resp.json().get("releases", [])
        if not releases:
            return []

        release_id = releases[0].get("id")
        if release_id is None:
            return []

        dates_resp = get_with_retry(
            client,
            f"{self.config.fred_base_url}/release/dates",
            params={"release_id": release_id, "api_key": api_key, "file_type": "json"},
            max_retries=self.config.max_retries,
            backoff_base_seconds=self.config.backoff_base_seconds,
            sleep_fn=self._sleep_fn,
        )
        raw_dates = dates_resp.json().get("release_dates", [])
        parsed: list[datetime] = []
        for entry in raw_dates:
            if "date" in entry:
                d = date.fromisoformat(str(entry["date"]))
                parsed.append(datetime(d.year, d.month, d.day, 13, 30, tzinfo=UTC))
        return sorted(parsed)

    def _fetch_observations(
        self,
        client: httpx.Client,
        params: dict[str, Any],
    ) -> list[dict[str, Any]]:
        """Fetch all observation vintages, following FRED's offset pagination."""
        observations: list[dict[str, Any]] = []
        offset = 0
        while True:
            page_params = {
                **params,
                "limit": FRED_OBSERVATION_PAGE_SIZE,
                "offset": offset,
            }
            response = get_with_retry(
                client,
                f"{self.config.fred_base_url}/series/observations",
                params=page_params,
                max_retries=self.config.max_retries,
                backoff_base_seconds=self.config.backoff_base_seconds,
                sleep_fn=self._sleep_fn,
            )
            page_data = response.json()
            page = page_data.get("observations", [])
            if not page:
                total_count = page_data.get("count")
                if total_count is not None and offset < int(total_count):
                    raise RuntimeError(
                        "FRED observation pagination ended before the reported result count"
                    )
                break
            observations.extend(page)
            offset += len(page)
            total_count = page_data.get("count")
            if total_count is not None:
                if offset >= int(total_count):
                    break
                continue
            if len(page) < FRED_OBSERVATION_PAGE_SIZE:
                break
        return observations

    def fetch(
        self,
        series_ids: Sequence[str],
        *,
        observation_start: date | None = None,
        observation_end: date | None = None,
        realtime_start: date | None = None,
        realtime_end: date | None = None,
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
                release_timestamps = self._fetch_release_dates(client, series_id, api_key)
                params: dict[str, Any] = {
                    "series_id": series_id,
                    "api_key": api_key,
                    "file_type": "json",
                    # Output type 1 returns observations by real-time period,
                    # including revised values for the same observation date.
                    "output_type": 1,
                    "realtime_start": (realtime_start or date(1776, 7, 4)).isoformat(),
                    "realtime_end": (realtime_end or date(9999, 12, 31)).isoformat(),
                }
                if observation_start is not None:
                    params["observation_start"] = observation_start.isoformat()
                if observation_end is not None:
                    params["observation_end"] = observation_end.isoformat()

                observations = self._fetch_observations(client, params)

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
                        release_timing_unknown = False
                        if obs.get("released_at"):
                            released_at = _parse_release_ts(str(obs["released_at"]))
                        elif obs.get("realtime_start"):
                            rt = date.fromisoformat(str(obs["realtime_start"]))
                            matching_rt = [
                                ts for ts in release_timestamps if ts.date() == rt
                            ]
                            released_at = (
                                matching_rt[0]
                                if matching_rt
                                else datetime(rt.year, rt.month, rt.day, 23, 59, 59, tzinfo=UTC)
                            )
                        else:
                            release_timing_unknown = True
                            issues.append(
                                QualityIssue(
                                    table_name="macro_series",
                                    rule_name="fred_unknown_release_timing",
                                    offending_key=f"{series_id}|{obs_date_str}",
                                    reason=(
                                        "missing released_at and realtime_start; "
                                        "release timing unknown"
                                    ),
                                )
                            )
                            if release_timestamps:
                                matching = [
                                    ts for ts in release_timestamps if ts.date() >= obs_date
                                ]
                                released_at = (
                                    matching[0] if matching else release_timestamps[-1]
                                )
                            else:
                                released_at = datetime(
                                    obs_date.year,
                                    obs_date.month,
                                    obs_date.day,
                                    23,
                                    59,
                                    59,
                                    tzinfo=UTC,
                                )
                        rows.append(
                            {
                                "series_id": series_id,
                                "observation_date": obs_date,
                                "value": value,
                                "released_at": released_at,
                                "source": self.source_name,
                                "release_timing_unknown": release_timing_unknown,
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
