"""Tests for the store layer: Parquet cache, as_of point-in-time queries, and split adjustments."""

from __future__ import annotations

from datetime import UTC, date, datetime
from pathlib import Path

import polars as pl
import pytest

from marketdata.store import (
    MarketDataStore,
    adjust_prices,
    cache_path_for,
    read_parquet,
    write_parquet,
)


def test_parquet_cache_roundtrip(tmp_path: Path) -> None:
    df = pl.DataFrame(
        {
            "series_id": ["CPIAUCSL"],
            "observation_date": [date(2024, 1, 1)],
            "value": [308.4],
            "released_at": [datetime(2024, 2, 13, 13, 30, tzinfo=UTC)],
            "source": ["fred"],
        }
    )
    path = cache_path_for(tmp_path, "fred", "macro_series", "CPIAUCSL")
    write_parquet(df, path)
    assert path.exists()

    loaded = read_parquet(path)
    assert loaded.equals(df)


def test_parquet_write_failure_keeps_existing_cache_atomic(tmp_path: Path, monkeypatch) -> None:
    path = tmp_path / "atomic.parquet"
    original = pl.DataFrame({"value": [1]})
    original.write_parquet(path)

    def fail_write(self, destination, *args, **kwargs):
        Path(destination).write_bytes(b"partial")
        raise OSError("simulated disk failure")

    monkeypatch.setattr(pl.DataFrame, "write_parquet", fail_write)
    with pytest.raises(OSError, match="simulated disk failure"):
        write_parquet(pl.DataFrame({"value": [2]}), path)
    assert read_parquet(path).equals(original)
    assert list(tmp_path.glob(".atomic.parquet.*.tmp")) == []


def test_as_of_excludes_future_fundamentals_and_handles_restatements(tmp_path: Path) -> None:
    with MarketDataStore(tmp_path / "pit.duckdb") as store:
        store.init_schema()
        df = pl.DataFrame(
            {
                "security_id": ["SEC_AAPL", "SEC_AAPL", "SEC_AAPL"],
                "period_end": [date(2023, 12, 31), date(2023, 12, 31), date(2024, 3, 31)],
                "metric": ["revenue", "revenue", "revenue"],
                "value": [100.0, 102.0, 110.0],
                "filed_at": [
                    datetime(2024, 2, 1, 21, 0, tzinfo=UTC),
                    datetime(2024, 3, 15, 21, 0, tzinfo=UTC),  # restatement
                    datetime(2024, 5, 2, 21, 0, tzinfo=UTC),  # future relative to Feb/Apr
                ],
                "source": ["sec", "sec", "sec"],
            }
        )
        store.upsert_df("fundamentals", df, ["security_id", "period_end", "metric", "filed_at"])

        # Before any filing
        res0 = store.as_of("fundamentals", datetime(2024, 1, 15, 0, 0, tzinfo=UTC))
        assert res0.is_empty()

        # After initial filing, before restatement and before Q1 filing
        res1 = store.as_of("fundamentals", datetime(2024, 2, 15, 0, 0, tzinfo=UTC))
        assert res1.height == 1
        assert res1["value"].to_list() == [100.0]

        # After restatement, before Q1 filing
        res2 = store.as_of("fundamentals", datetime(2024, 4, 1, 0, 0, tzinfo=UTC))
        assert res2.height == 1
        assert res2["value"].to_list() == [102.0]

        # After Q1 filing
        res3 = store.as_of("fundamentals", datetime(2024, 5, 3, 0, 0, tzinfo=UTC))
        assert res3.height == 2
        assert res3["value"].to_list() == [102.0, 110.0]


def test_as_of_excludes_future_macro_and_handles_revisions(tmp_path: Path) -> None:
    with MarketDataStore(tmp_path / "macro.duckdb") as store:
        store.init_schema()
        df = pl.DataFrame(
            {
                "series_id": ["GDP", "GDP", "GDP"],
                "observation_date": [date(2024, 1, 1), date(2024, 1, 1), date(2024, 4, 1)],
                "value": [28000.0, 28150.0, 28500.0],
                "released_at": [
                    datetime(2024, 4, 25, 12, 30, tzinfo=UTC),
                    datetime(2024, 5, 30, 12, 30, tzinfo=UTC),  # revision
                    datetime(2024, 7, 25, 12, 30, tzinfo=UTC),  # Q2 release
                ],
                "source": ["fred", "fred", "fred"],
            }
        )
        store.upsert_df("macro_series", df, ["series_id", "observation_date", "released_at"])

        r_early = store.as_of("macro_series", datetime(2024, 4, 25, 12, 29, tzinfo=UTC))
        assert r_early.is_empty()

        r_init = store.as_of("macro_series", datetime(2024, 5, 1, 0, 0, tzinfo=UTC))
        assert r_init["value"].to_list() == [28000.0]

        r_rev = store.as_of("macro_series", datetime(2024, 6, 1, 0, 0, tzinfo=UTC))
        assert r_rev["value"].to_list() == [28150.0]


def test_as_of_index_membership(tmp_path: Path) -> None:
    with MarketDataStore(tmp_path / "idx.duckdb") as store:
        store.init_schema()
        df = pl.DataFrame(
            {
                "index_id": ["SP500", "SP500"],
                "security_id": ["SEC_OLD", "SEC_NEW"],
                "start_date": [date(2020, 1, 1), date(2024, 6, 1)],
                "end_date": [date(2024, 5, 31), None],
            }
        )
        store.upsert_df("index_membership", df, ["index_id", "security_id", "start_date"])

        before = store.as_of(
            "index_membership", datetime(2024, 3, 1, tzinfo=UTC), index_id="SP500"
        )
        assert before["security_id"].to_list() == ["SEC_OLD"]

        after = store.as_of(
            "index_membership", datetime(2024, 6, 15, tzinfo=UTC), index_id="SP500"
        )
        assert after["security_id"].to_list() == ["SEC_NEW"]


def test_adjust_prices_known_split() -> None:
    # 4-for-1 split on 2020-08-31
    prices = pl.DataFrame(
        {
            "security_id": ["SEC_AAPL", "SEC_AAPL", "SEC_AAPL"],
            "date": [date(2020, 8, 28), date(2020, 8, 31), date(2020, 9, 1)],
            "open": [500.0, 127.0, 130.0],
            "high": [508.0, 131.0, 134.0],
            "low": [496.0, 126.0, 129.0],
            "close": [500.0, 129.0, 132.0],
            "volume": [10_000_000.0, 40_000_000.0, 42_000_000.0],
        }
    )
    actions = pl.DataFrame(
        {
            "security_id": ["SEC_AAPL"],
            "action_type": ["split"],
            "ex_date": [date(2020, 8, 31)],
            "value": [4.0],
            "source": ["manual"],
        }
    )

    adjusted = adjust_prices(prices, actions)
    assert adjusted["split_adj_close"].to_list() == [125.0, 129.0, 132.0]
    assert adjusted["split_adj_open"].to_list() == [125.0, 127.0, 130.0]
    assert adjusted["split_adj_volume"].to_list() == [40_000_000.0, 40_000_000.0, 42_000_000.0]


def test_adjust_prices_compounds_splits_and_ignores_dividends() -> None:
    prices = pl.DataFrame(
        {
            "security_id": ["A", "A", "A", "B"],
            "date": [date(2019, 1, 1), date(2020, 1, 1), date(2021, 1, 1), date(2019, 1, 1)],
            "open": [100.0, 100.0, 100.0, 50.0],
            "high": [101.0, 101.0, 101.0, 51.0],
            "low": [99.0, 99.0, 99.0, 49.0],
            "close": [100.0, 100.0, 100.0, 50.0],
            "volume": [10.0, 10.0, 10.0, 20.0],
        }
    )
    actions = pl.DataFrame(
        {
            "security_id": ["A", "A", "A"],
            "action_type": ["split", "split", "dividend"],
            "ex_date": [date(2020, 1, 1), date(2021, 1, 1), date(2020, 6, 1)],
            "value": [2.0, 3.0, 1.5],
        }
    )
    adjusted = adjust_prices(prices, actions)
    assert adjusted["split_adj_close"].to_list() == [
        pytest.approx(100 / 6),
        pytest.approx(100 / 3),
        100.0,
        50.0,
    ]
    assert adjusted["split_adj_volume"].to_list() == [60.0, 30.0, 10.0, 20.0]


def test_upsert_is_idempotent(tmp_path: Path) -> None:
    with MarketDataStore(tmp_path / "idem.duckdb") as store:
        store.init_schema()
        df = pl.DataFrame(
            {
                "security_id": ["SEC_1"],
                "ticker": ["AAPL"],
                "exchange": ["XNAS"],
                "currency": ["USD"],
                "figi_or_isin": ["BBG000B9XRY4"],
                "valid_from": [date(1980, 12, 12)],
                "valid_to": [None],
            },
            schema_overrides={"valid_to": pl.Date},
        )
        store.upsert_df("securities", df, ["security_id"])
        store.upsert_df("securities", df, ["security_id"])
        res = store.query_pl("SELECT * FROM securities")
        assert res.height == 1


def test_price_revision_history_keeps_original_and_corrected_as_of_values(
    tmp_path: Path,
) -> None:
    first_seen = datetime(2024, 1, 4, 18, 0, tzinfo=UTC)
    correction_seen = datetime(2024, 1, 6, 18, 0, tzinfo=UTC)
    original = pl.DataFrame(
        {
            "security_id": ["AAPL"],
            "date": [date(2024, 1, 4)],
            "open": [180.0],
            "high": [185.0],
            "low": [179.0],
            "close": [182.0],
            "volume": [1_000_000.0],
            "adj_close": [182.0],
            "source": ["csv"],
            "ingested_at": [first_seen],
        }
    )
    identical_reingest = original.with_columns(
        pl.lit(correction_seen).alias("ingested_at")
    )
    corrected = identical_reingest.with_columns(pl.lit(183.5).alias("close"))
    before_correction = datetime(2024, 1, 5, 12, 0, tzinfo=UTC)
    after_correction = datetime(2024, 1, 7, 12, 0, tzinfo=UTC)

    with MarketDataStore(tmp_path / "price-revisions.duckdb") as store:
        store.init_schema()
        store.upsert_df("prices_daily", original, ["security_id", "date"])
        store.upsert_df("prices_daily", identical_reingest, ["security_id", "date"])
        assert store.as_of(
            "prices_daily", before_correction, security_id="AAPL"
        )["close"].to_list() == [182.0]

        store.upsert_df("prices_daily", corrected, ["security_id", "date"])
        assert store.as_of(
            "prices_daily", before_correction, security_id="AAPL"
        )["close"].to_list() == [182.0]
        assert store.as_of(
            "prices_daily", after_correction, security_id="AAPL"
        )["close"].to_list() == [183.5]
        assert store.query_pl("SELECT count(*) AS n FROM prices_daily_history")["n"].item() == 2


def test_upsert_logs_dropped_duplicate_keys(tmp_path: Path) -> None:
    with MarketDataStore(tmp_path / "duplicates.duckdb") as store:
        store.init_schema()
        duplicate = pl.DataFrame(
            {
                "security_id": ["SEC_1", "SEC_1"],
                "date": [date(2024, 1, 2), date(2024, 1, 2)],
                "open": [10.0, 10.0],
                "high": [11.0, 11.0],
                "low": [9.0, 9.0],
                "close": [10.0, 10.5],
                "volume": [100.0, 100.0],
                "adj_close": [None, None],
                "source": ["csv", "csv"],
                "ingested_at": [datetime(2024, 1, 3, tzinfo=UTC)] * 2,
            },
            schema_overrides={"adj_close": pl.Float64},
        )
        assert store.upsert_df("prices_daily", duplicate, ["security_id", "date"]) == 1
        logged = store.query_pl(
            "SELECT rule_name, offending_key FROM quality_log WHERE rule_name = ?",
            ["duplicate_key_dropped"],
        )
        assert logged.height == 1
        assert logged["offending_key"][0] == "SEC_1|2024-01-02"


def test_adjust_prices_preserves_vendor_adjusted_close() -> None:
    prices = pl.DataFrame(
        {
            "security_id": ["A"],
            "date": [date(2020, 1, 1)],
            "open": [100.0], "high": [101.0], "low": [99.0], "close": [100.0],
            "volume": [10.0], "adj_close": [97.5],
        }
    )
    actions = pl.DataFrame(
        {
            "security_id": ["A"], "action_type": ["split"],
            "ex_date": [date(2021, 1, 1)], "value": [2.0],
        }
    )
    adjusted = adjust_prices(prices, actions)
    assert adjusted["adj_close"].to_list() == [97.5]
    assert adjusted["split_adj_close"].to_list() == [50.0]


@pytest.mark.parametrize("factor", [0.0, -2.0, float("inf"), float("nan")])
def test_adjust_prices_rejects_invalid_split_factor(factor: float) -> None:
    prices = pl.DataFrame(
        {"security_id": ["A"], "date": [date(2020, 1, 1)], "open": [1.0], "high": [1.0],
         "low": [1.0], "close": [1.0], "volume": [1.0]}
    )
    actions = pl.DataFrame(
        {
            "security_id": ["A"], "action_type": ["split"],
            "ex_date": [date(2021, 1, 1)], "value": [factor],
        }
    )
    with pytest.raises(ValueError, match="split action values"):
        adjust_prices(prices, actions)
