"""Tiingo daily EOD equity prices adapter."""

from __future__ import annotations

import time
from collections.abc import Callable, Sequence
from datetime import UTC, date, datetime
from typing import Any
from urllib.parse import quote

import httpx
import polars as pl

from marketdata.adapters.base import AdapterResult, BaseAdapter, QualityIssue, ValidationReport
from marketdata.adapters.http import get_with_retry
from marketdata.config import MarketDataConfig
from marketdata.exchange_calendars import session_close_utc

PRICES_SCHEMA: dict[str, pl.DataType] = {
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
}


class TiingoAdapter(BaseAdapter):
    """Fetches daily EOD bars from Tiingo with pagination and 429 retry."""

    source_name = "tiingo"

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
        tickers: Sequence[str],
        *,
        start_date: date,
        end_date: date,
        page_size: int = 500,
        security_id_map: dict[str, str] | None = None,
        exchange_map: dict[str, str] | None = None,
        ingested_at: datetime | None = None,
        max_pages: int = 1000,
    ) -> AdapterResult:
        """Fetch daily EOD bars for ``tickers`` and return canonical ``prices_daily`` rows."""
        if self.config.tiingo_api_key is None:
            raise ValueError("TIINGO_API_KEY environment variable is required")
        if page_size <= 0 or max_pages <= 0:
            raise ValueError("page_size and max_pages must be positive")

        token = self.config.tiingo_api_key.get_secret_value()
        headers = {
            "Content-Type": "application/json",
            "Authorization": f"Token {token}",
        }
        explicit_ingested_at = (
            ingested_at.astimezone(UTC)
            if ingested_at is not None and ingested_at.tzinfo is not None
            else ingested_at.replace(tzinfo=UTC)
            if ingested_at is not None
            else None
        )
        rows: list[dict[str, Any]] = []
        issues: list[QualityIssue] = []
        rows_read = 0

        owns_client = self._client is None
        client = self._client or httpx.Client(timeout=30.0)
        try:
            for ticker in tickers:
                sec_id = (security_id_map or {}).get(ticker, ticker)
                offset = 0
                pages = 0
                while True:
                    if pages >= max_pages:
                        raise RuntimeError(f"Tiingo pagination exceeded {max_pages} pages")
                    pages += 1
                    encoded_ticker = quote(ticker, safe="")
                    url = f"{self.config.tiingo_base_url}/tiingo/daily/{encoded_ticker}/prices"
                    params = {
                        "startDate": start_date.isoformat(),
                        "endDate": end_date.isoformat(),
                        "format": "json",
                        "limit": page_size,
                        "offset": offset,
                    }
                    resp = get_with_retry(
                        client,
                        url,
                        params=params,
                        headers=headers,
                        max_retries=self.config.max_retries,
                        backoff_base_seconds=self.config.backoff_base_seconds,
                        sleep_fn=self._sleep_fn,
                    )
                    payload = resp.json()
                    if not isinstance(payload, list) or not payload:
                        break

                    for item in payload:
                        rows_read += 1
                        try:
                            bar_date = datetime.fromisoformat(
                                str(item["date"]).replace("Z", "+00:00")
                            ).date()
                            close_at = session_close_utc(
                                (exchange_map or {}).get(sec_id, self.config.default_exchange),
                                bar_date,
                            )
                            available_at = explicit_ingested_at or close_at
                            rows.append(
                                {
                                    "security_id": sec_id,
                                    "date": bar_date,
                                    "open": float(item["open"]),
                                    "high": float(item["high"]),
                                    "low": float(item["low"]),
                                    "close": float(item["close"]),
                                    "volume": float(item["volume"]),
                                    "adj_close": (
                                        float(item["adjClose"])
                                        if item.get("adjClose") is not None
                                        else None
                                    ),
                                    "source": self.source_name,
                                    "ingested_at": available_at,
                                    "session_close": close_at,
                                }
                            )
                        except (KeyError, TypeError, ValueError) as exc:
                            issues.append(
                                QualityIssue(
                                    table_name="prices_daily",
                                    rule_name="tiingo_row_parse",
                                    offending_key=f"{sec_id}|{item.get('date', 'unknown')}",
                                    reason=str(exc),
                                )
                            )

                    if len(payload) < page_size:
                        break
                    offset += page_size
        finally:
            if owns_client:
                client.close()

        df = (
            pl.DataFrame(rows, schema=PRICES_SCHEMA)
            if rows
            else pl.DataFrame(schema=PRICES_SCHEMA)
        )
        return AdapterResult(
            table_name="prices_daily",
            key_columns=("security_id", "date"),
            data=df,
            source=self.source_name,
            report=ValidationReport(
                rows_read=rows_read,
                rows_valid=len(rows),
                rows_invalid=len(issues),
                issues=issues,
            ),
        )
