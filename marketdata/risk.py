"""Historical one-day VaR backtests over daily prices in the local store."""

from __future__ import annotations

import math
from collections.abc import Mapping, Sequence
from datetime import date

import polars as pl

from marketdata.store import MarketDataStore

VAR_SCHEMA = {
    "portfolio": pl.Utf8,
    "date": pl.Date,
    "confidence_level": pl.Float64,
    "lookback": pl.UInt32,
    "portfolio_return": pl.Float64,
    "var_loss_fraction": pl.Float64,
    "actual_loss_fraction": pl.Float64,
    "portfolio_value": pl.Float64,
    "var_amount": pl.Float64,
    "actual_loss_amount": pl.Float64,
    "breach": pl.Boolean,
}


def historical_var_backtest(
    store: MarketDataStore,
    security_ids: Sequence[str],
    *,
    confidence_level: float = 0.95,
    lookback: int = 252,
    portfolio_value: float = 100_000.0,
    weights: Mapping[str, float] | None = None,
    start_date: date | None = None,
    end_date: date | None = None,
) -> pl.DataFrame:
    """Return one-day historical VaR forecasts and realized breaches.

    The portfolio is rebalanced to the supplied long-only weights each day. If
    weights are omitted, constituents receive equal weights. VaR is the empirical
    ``confidence_level`` quantile of trailing daily losses; gains count as zero
    loss. Prices use ``adj_close`` where present and otherwise ``close``.

    This is a retrospective backtest over the store's current price rows. Vendor
    corrections to historical prices can therefore change previous results.
    """
    ids = tuple(dict.fromkeys(str(value).strip() for value in security_ids))
    if not ids or any(not value for value in ids):
        raise ValueError("security_ids must contain at least one non-empty ID")
    if not math.isfinite(confidence_level) or not 0.0 < confidence_level < 1.0:
        raise ValueError("confidence_level must be between 0 and 1")
    if lookback < 1:
        raise ValueError("lookback must be at least 1")
    if not math.isfinite(portfolio_value) or portfolio_value <= 0:
        raise ValueError("portfolio_value must be finite and greater than zero")
    if start_date is not None and end_date is not None and start_date > end_date:
        raise ValueError("start_date must be on or before end_date")

    if weights is None:
        normalized_weights = {security_id: 1.0 / len(ids) for security_id in ids}
    else:
        if set(weights) != set(ids):
            raise ValueError("weights must provide exactly one weight for each security_id")
        raw_weights = {security_id: float(weights[security_id]) for security_id in ids}
        if any(not math.isfinite(value) or value < 0 for value in raw_weights.values()):
            raise ValueError("weights must be finite and non-negative")
        total_weight = sum(raw_weights.values())
        if total_weight <= 0:
            raise ValueError("weights must sum to more than zero")
        normalized_weights = {
            security_id: value / total_weight for security_id, value in raw_weights.items()
        }

    store.init_schema()
    placeholders = ", ".join("?" for _ in ids)
    sql = (
        "SELECT security_id, date, COALESCE(adj_close, close) AS price "
        f"FROM prices_daily WHERE security_id IN ({placeholders})"
    )
    params: list[object] = list(ids)
    if end_date is not None:
        sql += " AND date <= ?"
        params.append(end_date)
    sql += " ORDER BY date, security_id"
    prices = store.query_pl(sql, params)

    prices_by_date: dict[date, dict[str, float]] = {}
    for row in prices.iter_rows(named=True):
        price = float(row["price"])
        if not math.isfinite(price) or price <= 0:
            raise ValueError(
                f"price must be finite and positive for {row['security_id']} on {row['date']}"
            )
        prices_by_date.setdefault(row["date"], {})[row["security_id"]] = price

    dates = [
        session_date
        for session_date in sorted(prices_by_date)
        if len(prices_by_date[session_date]) == len(ids)
    ]
    if len(dates) < lookback + 2:
        raise ValueError(
            f"at least {lookback + 2} complete daily price rows are required for this lookback"
        )

    returns: list[float | None] = [None]
    for previous_date, current_date in zip(dates, dates[1:], strict=False):
        portfolio_return = sum(
            normalized_weights[security_id]
            * (
                prices_by_date[current_date][security_id]
                / prices_by_date[previous_date][security_id]
                - 1.0
            )
            for security_id in ids
        )
        returns.append(portfolio_return)

    portfolio_name = ",".join(ids)
    rows: list[dict[str, object]] = []
    for index in range(lookback + 1, len(dates)):
        session_date = dates[index]
        if start_date is not None and session_date < start_date:
            continue
        historical_losses = sorted(
            max(0.0, -float(value)) for value in returns[index - lookback : index]
        )
        var_loss_fraction = _linear_quantile(historical_losses, confidence_level)
        portfolio_return = float(returns[index])
        actual_loss_fraction = max(0.0, -portfolio_return)
        rows.append(
            {
                "portfolio": portfolio_name,
                "date": session_date,
                "confidence_level": confidence_level,
                "lookback": lookback,
                "portfolio_return": portfolio_return,
                "var_loss_fraction": var_loss_fraction,
                "actual_loss_fraction": actual_loss_fraction,
                "portfolio_value": portfolio_value,
                "var_amount": var_loss_fraction * portfolio_value,
                "actual_loss_amount": actual_loss_fraction * portfolio_value,
                "breach": actual_loss_fraction > var_loss_fraction,
            }
        )

    if not rows:
        raise ValueError("no backtest dates remain after applying start_date")
    return pl.DataFrame(rows, schema=VAR_SCHEMA)


def summarize_var_backtest(backtest: pl.DataFrame) -> pl.DataFrame:
    """Summarize observation and VaR-breach counts for one backtest result."""
    if backtest.is_empty():
        raise ValueError("backtest must contain at least one observation")
    return backtest.group_by("portfolio").agg(
        pl.col("confidence_level").first(),
        pl.col("lookback").first(),
        pl.len().alias("observations"),
        pl.col("breach").sum().cast(pl.UInt32).alias("breaches"),
        pl.col("breach").mean().alias("breach_rate"),
        pl.col("var_amount").mean().alias("mean_var_amount"),
        pl.col("var_amount").last().alias("latest_var_amount"),
    ).sort("portfolio")


def _linear_quantile(values: Sequence[float], probability: float) -> float:
    if not values:
        raise ValueError("quantile requires at least one value")
    position = (len(values) - 1) * probability
    lower = math.floor(position)
    upper = math.ceil(position)
    if lower == upper:
        return values[lower]
    fraction = position - lower
    return values[lower] * (1.0 - fraction) + values[upper] * fraction
