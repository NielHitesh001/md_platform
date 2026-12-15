"""Exchange calendar helpers shared by daily-price ingestion paths."""

from __future__ import annotations

from datetime import UTC, date, datetime
from functools import lru_cache

import pandas_market_calendars as mcal

_CALENDAR_ALIASES = {
    "ARCX": "NYSEARCA",
    "BATS": "BATS",
    "CBOE BZX": "BATS",
    "NASDAQ": "NASDAQ",
    "NASDAQ GLOBAL SELECT MARKET": "NASDAQ",
    "NASDAQ GLOBAL MARKET": "NASDAQ",
    "NASDAQ CAPITAL MARKET": "NASDAQ",
    "NEW YORK STOCK EXCHANGE": "NYSE",
    "NYSE": "NYSE",
    "NYSE AMERICAN": "NYSE",
    "NYSE ARCA": "NYSEARCA",
    "XNYS": "NYSE",
    "XNAS": "NASDAQ",
}


def calendar_name(exchange: str) -> str:
    """Resolve common exchange labels and MICs to pandas-market-calendars names."""
    normalized = exchange.strip().upper()
    return _CALENDAR_ALIASES.get(normalized, normalized)


@lru_cache(maxsize=32)
def _calendar(exchange: str):
    return mcal.get_calendar(calendar_name(exchange))


@lru_cache(maxsize=8192)
def session_close_utc(exchange: str, session_date: date) -> datetime:
    """Return the exchange's scheduled close for a session as an aware UTC value."""
    schedule = _calendar(exchange).schedule(
        start_date=session_date.isoformat(), end_date=session_date.isoformat()
    )
    if schedule.empty:
        raise ValueError(f"{session_date} is not a trading session for {exchange}")
    close = schedule.iloc[0]["market_close"].to_pydatetime()
    return close.astimezone(UTC)
