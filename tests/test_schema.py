"""Tests for config and database schema DDL creation."""

from __future__ import annotations

from pathlib import Path

import duckdb

from marketdata.config import MarketDataConfig
from marketdata.schema import ALL_TABLES, CORE_TABLE_DDL


def test_create_database_from_scratch(tmp_path: Path) -> None:
    db_file = tmp_path / "test.duckdb"
    conn = duckdb.connect(str(db_file))
    try:
        for table_name in ALL_TABLES:
            conn.execute(CORE_TABLE_DDL[table_name])

        rows = conn.execute(
            "SELECT table_name FROM information_schema.tables WHERE table_schema = 'main'"
        ).fetchall()
        created = {r[0] for r in rows}

        expected = {
            "securities",
            "prices_daily",
            "corporate_actions",
            "index_membership",
            "fundamentals",
            "macro_series",
            "quality_log",
        }
        assert expected.issubset(created)

        # Verify key columns exist on each table
        sec_cols = {
            r[1] for r in conn.execute("PRAGMA table_info('securities')").fetchall()
        }
        assert {
            "security_id",
            "ticker",
            "exchange",
            "currency",
            "figi_or_isin",
            "valid_from",
            "valid_to",
        }.issubset(sec_cols)

        fund_cols = {
            r[1] for r in conn.execute("PRAGMA table_info('fundamentals')").fetchall()
        }
        assert {"security_id", "period_end", "metric", "value", "filed_at", "source"}.issubset(
            fund_cols
        )

        macro_cols = {
            r[1] for r in conn.execute("PRAGMA table_info('macro_series')").fetchall()
        }
        assert {"series_id", "observation_date", "value", "released_at", "source"}.issubset(
            macro_cols
        )
    finally:
        conn.close()


def test_config_reads_env_and_hides_secrets(monkeypatch) -> None:
    monkeypatch.setenv("TIINGO_API_KEY", "secret-tiingo-token")
    monkeypatch.setenv("FRED_API_KEY", "secret-fred-token")

    cfg = MarketDataConfig()
    assert cfg.tiingo_api_key is not None
    assert cfg.tiingo_api_key.get_secret_value() == "secret-tiingo-token"
    assert cfg.fred_api_key is not None
    assert cfg.fred_api_key.get_secret_value() == "secret-fred-token"

    # Secrets must not appear in repr or str
    assert "secret-tiingo-token" not in repr(cfg)
    assert "secret-fred-token" not in repr(cfg)
