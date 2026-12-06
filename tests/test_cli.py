"""Tests for the marketdata CLI (init, ingest, validate)."""

from __future__ import annotations

from pathlib import Path

from marketdata.cli import main
from marketdata.store import MarketDataStore

FIXTURE_CSV = Path(__file__).parent / "fixtures" / "prices_sample.csv"


def test_cli_init_ingest_csv_and_validate(tmp_path: Path, capsys) -> None:
    db_path = tmp_path / "cli.duckdb"
    pq_dir = tmp_path / "parquet"

    rc_init = main(["--db", str(db_path), "--parquet-dir", str(pq_dir), "init"])
    assert rc_init == 0
    assert db_path.exists()
    assert "Initialized database" in capsys.readouterr().out

    rc_ingest = main(
        [
            "--db",
            str(db_path),
            "--parquet-dir",
            str(pq_dir),
            "ingest",
            "--source",
            "csv",
            "--file",
            str(FIXTURE_CSV),
        ]
    )
    assert rc_ingest == 0
    out_ingest = capsys.readouterr().out
    assert "Ingested 3 rows into prices_daily" in out_ingest
    assert "1 issues logged" in out_ingest

    rc_val = main(["--db", str(db_path), "--parquet-dir", str(pq_dir), "validate"])
    assert rc_val == 0
    assert "Validation complete:" in capsys.readouterr().out

    with MarketDataStore(db_path) as store:
        assert store.query_pl("SELECT * FROM prices_daily").height == 3
        assert store.query_pl("SELECT * FROM quality_log").height >= 1
