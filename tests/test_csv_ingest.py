"""Tests for CsvAdapter and idempotent ingestion loader."""

from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path

from marketdata.adapters import CsvAdapter
from marketdata.ingest import ingest_result
from marketdata.store import MarketDataStore, read_parquet

FIXTURE_CSV = Path(__file__).parent / "fixtures" / "prices_sample.csv"


def test_csv_adapter_returns_canonical_and_report() -> None:
    adapter = CsvAdapter()
    result = adapter.fetch(FIXTURE_CSV, table_name="prices_daily")

    assert result.table_name == "prices_daily"
    assert result.report.rows_read == 4
    assert result.report.rows_valid == 3
    assert result.report.rows_invalid == 1
    assert result.data.height == 3
    assert result.report.issues[0].rule_name == "csv_row_parse"
    assert "SEC_BAD" in result.report.issues[0].offending_key


def test_csv_ingest_is_idempotent_and_logs_failures(tmp_path: Path) -> None:
    adapter = CsvAdapter()
    result = adapter.fetch(FIXTURE_CSV, table_name="prices_daily")

    with MarketDataStore(tmp_path / "csv.duckdb") as store:
        store.init_schema()
        summary1 = ingest_result(
            store, result, parquet_dir=tmp_path / "parquet", partition="sample"
        )
        assert summary1.rows_upserted == 3
        assert summary1.issues_logged == 1
        assert summary1.parquet_path is not None
        assert summary1.parquet_path.exists()
        assert read_parquet(summary1.parquet_path).height == 3

        # Rerun same ingestion -> same DB state for prices_daily
        summary2 = ingest_result(
            store, result, parquet_dir=tmp_path / "parquet", partition="sample"
        )
        assert summary2.rows_upserted == 3
        prices = store.query_pl("SELECT * FROM prices_daily")
        assert prices.height == 3

        qlog = store.query_pl("SELECT * FROM quality_log")
        assert qlog.height >= 1
        assert qlog["rule_name"][0] == "csv_row_parse"


def test_historical_backfill_is_available_by_bar_date(tmp_path: Path) -> None:
    csv_path = tmp_path / "backfill.csv"
    csv_path.write_text(
        "security_id,date,open,high,low,close,volume\n"
        "SEC_OLD,2020-06-30,10,11,9,10.5,100\n",
        encoding="utf-8",
    )
    result = CsvAdapter().fetch(csv_path, table_name="prices_daily")
    with MarketDataStore(tmp_path / "pit.duckdb") as store:
        store.init_schema()
        store.upsert_df("prices_daily", result.data, result.key_columns)
        visible = store.as_of("prices_daily", datetime(2020, 7, 1, tzinfo=UTC))
        assert visible.height == 1
        assert visible["security_id"][0] == "SEC_OLD"
