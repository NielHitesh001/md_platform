"""Tests for each quality check deliberately triggering every rule."""

from __future__ import annotations

from datetime import UTC, date, datetime
from pathlib import Path

import polars as pl

from marketdata.quality import (
    check_calendar_gaps,
    check_canonical_events,
    check_duplicate_keys,
    check_ohlc_consistency,
    check_positive_prices_and_volume,
    check_unexplained_moves,
    run_quality_checks,
)
from marketdata.store import MarketDataStore


def _base_prices(rows: list[dict[str, object]]) -> pl.DataFrame:
    return pl.DataFrame(rows)


def test_duplicate_keys_triggered() -> None:
    df = _base_prices(
        [
            {
                "security_id": "SEC_1",
                "date": date(2024, 1, 2),
                "open": 10.0,
                "high": 11.0,
                "low": 9.0,
                "close": 10.5,
                "volume": 100.0,
            },
            {
                "security_id": "SEC_1",
                "date": date(2024, 1, 2),
                "open": 10.0,
                "high": 11.0,
                "low": 9.0,
                "close": 10.5,
                "volume": 100.0,
            },
        ]
    )
    issues = check_duplicate_keys(df)
    assert len(issues) == 1
    assert issues[0].rule_name == "duplicate_security_date"
    assert issues[0].offending_key == "SEC_1|2024-01-02"


def test_invalid_canonical_event_header_is_flagged() -> None:
    events = pl.DataFrame(
        {
            "event_key": ["seg#0", "seg#1"],
            "message_type": [1, 99],
            "asset_class": [1, 1],
            "flags": [1, 0],
        }
    )
    issues = check_canonical_events(events)
    assert len(issues) == 1
    assert issues[0].table_name == "marketdata_events"
    assert issues[0].offending_key == "seg#1"


def test_ohlc_consistency_triggered() -> None:
    df = _base_prices(
        [
            {
                "security_id": "SEC_1",
                "date": date(2024, 1, 2),
                "open": 10.0,
                "high": 9.5,  # high < open
                "low": 9.0,
                "close": 10.2,
                "volume": 100.0,
            }
        ]
    )
    issues = check_ohlc_consistency(df)
    assert len(issues) == 1
    assert issues[0].rule_name == "ohlc_consistency"


def test_non_positive_prices_and_negative_volume_triggered() -> None:
    df = _base_prices(
        [
            {
                "security_id": "SEC_1",
                "date": date(2024, 1, 2),
                "open": 0.0,
                "high": 10.0,
                "low": 0.0,
                "close": 10.0,
                "volume": 100.0,
            },
            {
                "security_id": "SEC_2",
                "date": date(2024, 1, 2),
                "open": 10.0,
                "high": 11.0,
                "low": 9.0,
                "close": 10.5,
                "volume": -5.0,
            },
        ]
    )
    issues = check_positive_prices_and_volume(df)
    assert len(issues) == 2
    assert {i.rule_name for i in issues} == {"non_positive_price_or_negative_volume"}


def test_non_finite_prices_and_volume_are_rejected() -> None:
    df = _base_prices([
        {"security_id": "NAN", "date": date(2024, 1, 2), "open": float("nan"),
         "high": 11.0, "low": 9.0, "close": 10.0, "volume": 100.0},
        {"security_id": "INF", "date": date(2024, 1, 2), "open": 10.0,
         "high": float("inf"), "low": 9.0, "close": 10.0, "volume": 100.0},
    ])
    issues = check_positive_prices_and_volume(df)
    assert len(issues) == 2
    assert {issue.offending_key.split("|")[0] for issue in issues} == {"NAN", "INF"}


def test_calendar_gaps_triggered() -> None:
    # 2024-01-02 (Tue), skip 2024-01-03 (Wed), 2024-01-04 (Thu) on XNYS
    df = _base_prices(
        [
            {
                "security_id": "SEC_1",
                "date": date(2024, 1, 2),
                "open": 10.0,
                "high": 11.0,
                "low": 9.0,
                "close": 10.5,
                "volume": 100.0,
            },
            {
                "security_id": "SEC_1",
                "date": date(2024, 1, 4),
                "open": 10.5,
                "high": 11.5,
                "low": 10.0,
                "close": 11.0,
                "volume": 120.0,
            },
        ]
    )
    issues = check_calendar_gaps(df, default_exchange="XNYS")
    assert len(issues) == 1
    assert issues[0].rule_name == "calendar_gap"
    assert issues[0].offending_key == "SEC_1|2024-01-03"


def test_unexplained_moves_triggered_and_split_explained() -> None:
    prices = _base_prices(
        [
            {
                "security_id": "SEC_UNEXPLAINED",
                "date": date(2024, 1, 2),
                "open": 100.0,
                "high": 101.0,
                "low": 99.0,
                "close": 100.0,
                "volume": 1000.0,
            },
            {
                "security_id": "SEC_UNEXPLAINED",
                "date": date(2024, 1, 3),
                "open": 150.0,
                "high": 155.0,
                "low": 148.0,
                "close": 150.0,  # +50% with no corporate action
                "volume": 2000.0,
            },
            {
                "security_id": "SEC_SPLIT",
                "date": date(2024, 1, 2),
                "open": 400.0,
                "high": 404.0,
                "low": 396.0,
                "close": 400.0,
                "volume": 1000.0,
            },
            {
                "security_id": "SEC_SPLIT",
                "date": date(2024, 1, 3),
                "open": 100.0,
                "high": 102.0,
                "low": 99.0,
                "close": 100.0,  # -75% raw, explained by 4-for-1 split
                "volume": 4000.0,
            },
        ]
    )
    actions = pl.DataFrame(
        {
            "security_id": ["SEC_SPLIT"],
            "action_type": ["split"],
            "ex_date": [date(2024, 1, 3)],
            "value": [4.0],
            "source": ["manual"],
        }
    )

    issues = check_unexplained_moves(prices, actions, threshold=0.25)
    assert len(issues) == 1
    assert issues[0].rule_name == "unexplained_large_move"
    assert issues[0].offending_key == "SEC_UNEXPLAINED|2024-01-03"


def test_run_quality_checks_logs_to_store_without_dropping(tmp_path: Path) -> None:
    now = datetime(2024, 1, 5, 0, 0, tzinfo=UTC)
    with MarketDataStore(tmp_path / "qual.duckdb") as store:
        store.init_schema()
        prices = pl.DataFrame(
            {
                "security_id": ["SEC_1"],
                "date": [date(2024, 1, 2)],
                "open": [10.0],
                "high": [9.0],  # bad OHLC
                "low": [8.0],
                "close": [9.5],
                "volume": [100.0],
                "adj_close": [None],
                "source": ["csv"],
                "ingested_at": [now],
            },
            schema_overrides={"adj_close": pl.Float64},
        )
        store.upsert_df("prices_daily", prices, ["security_id", "date"])
        issues = run_quality_checks(store)
        assert len(issues) == 1
        # Row is still in prices_daily (never dropped silently)
        assert store.query_pl("SELECT * FROM prices_daily").height == 1
        # Failure logged to quality_log
        qlog = store.query_pl("SELECT * FROM quality_log")
        assert qlog.height == 1
        assert qlog["rule_name"][0] == "ohlc_consistency"
