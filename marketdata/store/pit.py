"""Point-in-time query helpers (`as_of`)."""

from __future__ import annotations

from datetime import UTC, datetime
from typing import TYPE_CHECKING, Literal

import polars as pl

if TYPE_CHECKING:
    from marketdata.store.duckdb_store import MarketDataStore

PointInTimeTable = Literal[
    "fundamentals",
    "macro_series",
    "index_membership",
    "securities",
    "prices_daily",
]


def normalize_utc(ts: datetime) -> datetime:
    """Ensure a datetime is timezone-aware in UTC."""
    if ts.tzinfo is None:
        return ts.replace(tzinfo=UTC)
    return ts.astimezone(UTC)


def as_of(
    store: MarketDataStore,
    table: PointInTimeTable,
    ts: datetime,
    *,
    security_id: str | None = None,
    series_id: str | None = None,
    index_id: str | None = None,
    metric: str | None = None,
) -> pl.DataFrame:
    """Return only data known at timestamp ``ts`` (UTC)."""
    ts_utc = normalize_utc(ts)
    as_of_date = ts_utc.date()

    if table == "fundamentals":
        clauses = ["filed_at <= ?"]
        params: list[object] = [ts_utc]
        if security_id is not None:
            clauses.append("security_id = ?")
            params.append(security_id)
        if metric is not None:
            clauses.append("metric = ?")
            params.append(metric)
        where = " AND ".join(clauses)
        sql = f"""
            SELECT security_id, period_end, metric, value, filed_at, source
            FROM fundamentals
            WHERE {where}
            QUALIFY ROW_NUMBER() OVER (
                PARTITION BY security_id, period_end, metric
                ORDER BY filed_at DESC
            ) = 1
            ORDER BY security_id, period_end, metric
        """
        return store.query_pl(sql, params)

    if table == "macro_series":
        clauses = ["released_at <= ?"]
        params = [ts_utc]
        if series_id is not None:
            clauses.append("series_id = ?")
            params.append(series_id)
        where = " AND ".join(clauses)
        sql = f"""
            SELECT series_id, observation_date, value, released_at, source
            FROM macro_series
            WHERE {where}
            QUALIFY ROW_NUMBER() OVER (
                PARTITION BY series_id, observation_date
                ORDER BY released_at DESC
            ) = 1
            ORDER BY series_id, observation_date
        """
        return store.query_pl(sql, params)

    if table == "index_membership":
        clauses = ["start_date <= ?", "(end_date IS NULL OR end_date >= ?)"]
        params = [as_of_date, as_of_date]
        if index_id is not None:
            clauses.append("index_id = ?")
            params.append(index_id)
        if security_id is not None:
            clauses.append("security_id = ?")
            params.append(security_id)
        where = " AND ".join(clauses)
        sql = f"""
            SELECT index_id, security_id, start_date, end_date
            FROM index_membership
            WHERE {where}
            ORDER BY index_id, security_id, start_date
        """
        return store.query_pl(sql, params)

    if table == "securities":
        clauses = ["valid_from <= ?", "(valid_to IS NULL OR valid_to >= ?)"]
        params = [as_of_date, as_of_date]
        if security_id is not None:
            clauses.append("security_id = ?")
            params.append(security_id)
        where = " AND ".join(clauses)
        sql = f"""
            SELECT security_id, ticker, exchange, currency, figi_or_isin, valid_from, valid_to
            FROM securities
            WHERE {where}
            ORDER BY security_id
        """
        return store.query_pl(sql, params)

    if table == "prices_daily":
        clauses = [
            "date <= ?",
            "ingested_at <= ?",
            "(session_close IS NULL OR session_close <= ?)",
        ]
        params = [as_of_date, ts_utc, ts_utc]
        if security_id is not None:
            clauses.append("security_id = ?")
            params.append(security_id)
        where = " AND ".join(clauses)
        sql = f"""
            SELECT security_id, date, open, high, low, close, volume, adj_close, source,
                   ingested_at, session_close
            FROM prices_daily_history
            WHERE {where}
            QUALIFY ROW_NUMBER() OVER (
                PARTITION BY security_id, date
                ORDER BY ingested_at DESC
            ) = 1
            ORDER BY security_id, date
        """
        return store.query_pl(sql, params)

    raise ValueError(f"Unsupported point-in-time table: {table}")
