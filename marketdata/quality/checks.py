"""Data quality validation checks that log failures to ``quality_log``."""

from __future__ import annotations

from datetime import date

import pandas_market_calendars as mcal
import polars as pl

from marketdata.adapters.base import QualityIssue
from marketdata.ingest.loader import issues_to_df
from marketdata.store.adjustments import adjust_prices
from marketdata.store.duckdb_store import MarketDataStore


def _price_key(sec_id: str, d: date) -> str:
    return f"{sec_id}|{d.isoformat()}"


def check_duplicate_keys(prices_df: pl.DataFrame) -> list[QualityIssue]:
    """Flag duplicate (security_id, date) keys."""
    if prices_df.is_empty():
        return []
    dups = prices_df.group_by(["security_id", "date"]).len().filter(pl.col("len") > 1)
    return [
        QualityIssue(
            table_name="prices_daily",
            rule_name="duplicate_security_date",
            offending_key=_price_key(row["security_id"], row["date"]),
            reason=f"duplicate key appears {row['len']} times",
        )
        for row in dups.iter_rows(named=True)
    ]


def check_ohlc_consistency(prices_df: pl.DataFrame) -> list[QualityIssue]:
    """Flag rows where high < max(open, close) or low > min(open, close)."""
    if prices_df.is_empty():
        return []
    bad = prices_df.filter(
        (pl.col("high") < pl.max_horizontal("open", "close"))
        | (pl.col("low") > pl.min_horizontal("open", "close"))
        | (pl.col("high") < pl.col("low"))
    )
    return [
        QualityIssue(
            table_name="prices_daily",
            rule_name="ohlc_consistency",
            offending_key=_price_key(row["security_id"], row["date"]),
            reason=(
                f"inconsistent OHLC: O={row['open']}, H={row['high']}, "
                f"L={row['low']}, C={row['close']}"
            ),
        )
        for row in bad.iter_rows(named=True)
    ]


def check_positive_prices_and_volume(prices_df: pl.DataFrame) -> list[QualityIssue]:
    """Flag rows with non-positive prices or negative volume."""
    if prices_df.is_empty():
        return []
    bad = prices_df.filter(
        (pl.col("open") <= 0)
        | (pl.col("high") <= 0)
        | (pl.col("low") <= 0)
        | (pl.col("close") <= 0)
        | (pl.col("volume") < 0)
        | (~pl.col("open").is_finite())
        | (~pl.col("high").is_finite())
        | (~pl.col("low").is_finite())
        | (~pl.col("close").is_finite())
        | (~pl.col("volume").is_finite())
    )
    return [
        QualityIssue(
            table_name="prices_daily",
            rule_name="non_positive_price_or_negative_volume",
            offending_key=_price_key(row["security_id"], row["date"]),
            reason=(
                f"invalid values: O={row['open']}, H={row['high']}, "
                f"L={row['low']}, C={row['close']}, V={row['volume']}"
            ),
        )
        for row in bad.iter_rows(named=True)
    ]


def check_calendar_gaps(
    prices_df: pl.DataFrame,
    securities_df: pl.DataFrame | None = None,
    *,
    default_exchange: str = "XNYS",
) -> list[QualityIssue]:
    """Flag missing trading days against the exchange calendar."""
    if prices_df.is_empty():
        return []

    exchange_map: dict[str, str] = {}
    if securities_df is not None and not securities_df.is_empty():
        for row in securities_df.select("security_id", "exchange").iter_rows(named=True):
            exchange_map[row["security_id"]] = row["exchange"]

    issues: list[QualityIssue] = []
    calendars: dict[str, object] = {}

    for (sec_id,), group in prices_df.group_by(["security_id"]):
        dates_present = set(group["date"].to_list())
        if len(dates_present) < 2:
            continue
        min_d, max_d = min(dates_present), max(dates_present)
        exchange = exchange_map.get(str(sec_id), default_exchange)
        if exchange not in calendars:
            calendars[exchange] = mcal.get_calendar(exchange)
        cal = calendars[exchange]
        valid_days = cal.valid_days(  # type: ignore[attr-defined]
            start_date=min_d.isoformat(),
            end_date=max_d.isoformat(),
        )
        expected_dates = {ts.date() for ts in valid_days}
        missing = sorted(expected_dates - dates_present)
        for missing_d in missing:
            issues.append(
                QualityIssue(
                    table_name="prices_daily",
                    rule_name="calendar_gap",
                    offending_key=_price_key(str(sec_id), missing_d),
                    reason=f"missing trading day on {exchange} calendar",
                )
            )

    return issues


def check_unexplained_moves(
    prices_df: pl.DataFrame,
    actions_df: pl.DataFrame,
    *,
    threshold: float = 0.25,
) -> list[QualityIssue]:
    """Flag single-day moves above ``threshold`` not explained by a corporate action."""
    if prices_df.is_empty():
        return []

    adjusted = adjust_prices(prices_df, actions_df).sort(["security_id", "date"])
    with_ret = adjusted.with_columns(
        pl.col("split_adj_close").shift(1).over("security_id").alias("_prev_adj_close")
    ).with_columns(
        ((pl.col("split_adj_close") / pl.col("_prev_adj_close")) - 1.0).abs().alias("_abs_ret")
    )

    action_keys = set()
    if not actions_df.is_empty():
        for row in actions_df.select("security_id", "ex_date").iter_rows(named=True):
            action_keys.add((row["security_id"], row["ex_date"]))

    flagged = with_ret.filter(
        pl.col("_prev_adj_close").is_not_null() & (pl.col("_abs_ret") > threshold)
    )

    issues: list[QualityIssue] = []
    for row in flagged.iter_rows(named=True):
        if (row["security_id"], row["date"]) in action_keys:
            continue
        issues.append(
            QualityIssue(
                table_name="prices_daily",
                rule_name="unexplained_large_move",
                offending_key=_price_key(row["security_id"], row["date"]),
                reason=(
                    f"single-day move {row['_abs_ret']:.2%} exceeds threshold {threshold:.2%} "
                    "with no corporate action"
                ),
            )
        )
    return issues


def check_canonical_events(events_df: pl.DataFrame) -> list[QualityIssue]:
    """Flag canonical feed events with unsupported class, type, or flag bits."""
    if events_df.is_empty():
        return []
    # Older callers and stored frames predate explicit endian metadata and
    # always used the original little-endian format.
    if "byte_order" not in events_df.columns:
        events_df = events_df.with_columns(pl.lit(1, dtype=pl.UInt8).alias("byte_order"))
    bad = events_df.filter(
        (~pl.col("message_type").is_in([1, 2, 3, 4, 250, 251]))
        | (~pl.col("asset_class").is_in([1, 2, 3, 255]))
        | (pl.col("flags") > 31)
        | (~pl.col("byte_order").is_in([1, 2]))
    )
    return [
        QualityIssue(
            table_name="marketdata_events",
            rule_name="canonical_header_values",
            offending_key=str(row["event_key"]),
            reason=(
                f"unsupported type={row['message_type']} asset_class={row['asset_class']} "
                f"flags={row['flags']} byte_order={row['byte_order']}"
            ),
        )
        for row in bad.iter_rows(named=True)
    ]


def check_aggregated_bars(bars_df: pl.DataFrame) -> list[QualityIssue]:
    """Validate OHLCV, trade count, VWAP and session boundaries on generated bars."""
    if bars_df.is_empty():
        return []
    bad = bars_df.filter(
        (pl.col("open") <= 0)
        | (pl.col("high") < pl.max_horizontal("open", "close"))
        | (pl.col("low") > pl.min_horizontal("open", "close"))
        | (pl.col("high") < pl.col("low"))
        | (pl.col("volume") <= 0)
        | (pl.col("trade_count") == 0)
        | (pl.col("vwap") < pl.col("low"))
        | (pl.col("vwap") > pl.col("high"))
        | (pl.col("session_open") >= pl.col("session_close"))
    )
    return [
        QualityIssue(
            table_name="prices_daily_aggregated",
            rule_name="ohlcv_vwap_session_consistency",
            offending_key=f"{row['security_id']}|{row['date']}",
            reason="bar values, VWAP, trade count, or market session are inconsistent",
        )
        for row in bad.iter_rows(named=True)
    ]


def run_quality_checks(
    store: MarketDataStore,
    *,
    prices_df: pl.DataFrame | None = None,
    log_to_store: bool = True,
) -> list[QualityIssue]:
    """Run all price quality checks and optionally write failures to ``quality_log``."""
    target_prices = (
        prices_df if prices_df is not None else store.query_pl("SELECT * FROM prices_daily")
    )
    securities_df = store.query_pl("SELECT security_id, exchange FROM securities")
    actions_df = store.query_pl("SELECT * FROM corporate_actions")
    events_df = store.query_pl("SELECT * FROM marketdata_events")
    aggregated_df = store.query_pl("SELECT * FROM prices_daily_aggregated")

    issues: list[QualityIssue] = []
    issues.extend(check_duplicate_keys(target_prices))
    issues.extend(check_ohlc_consistency(target_prices))
    issues.extend(check_positive_prices_and_volume(target_prices))
    issues.extend(
        check_calendar_gaps(
            target_prices,
            securities_df,
            default_exchange=store.config.default_exchange,
        )
    )
    issues.extend(
        check_unexplained_moves(
            target_prices,
            actions_df,
            threshold=store.config.move_threshold,
        )
    )
    issues.extend(check_canonical_events(events_df))
    issues.extend(check_aggregated_bars(aggregated_df))

    if log_to_store and issues:
        store.log_quality_batch(issues_to_df(issues))

    return issues
