"""DuckDB connection manager and idempotent store operations."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import duckdb
import polars as pl

from marketdata.config import MarketDataConfig
from marketdata.schema import ALL_TABLES, CORE_TABLE_DDL
from marketdata.store.pit import PointInTimeTable
from marketdata.store.pit import as_of as pit_as_of


class MarketDataStore:
    """Local DuckDB-backed market data store."""

    def __init__(self, db_path: Path | str | None = None, config: MarketDataConfig | None = None):
        self.config = config or MarketDataConfig()
        resolved_path = Path(db_path) if db_path is not None else self.config.db_path
        if str(resolved_path) != ":memory:":
            resolved_path.parent.mkdir(parents=True, exist_ok=True)
        self.db_path = resolved_path
        self._conn: duckdb.DuckDBPyConnection | None = None

    @property
    def conn(self) -> duckdb.DuckDBPyConnection:
        if self._conn is None:
            self._conn = duckdb.connect(str(self.db_path))
            self._conn.execute("SET TimeZone = 'UTC'")
        return self._conn

    def __enter__(self) -> MarketDataStore:
        _ = self.conn
        return self

    def __exit__(self, exc_type: object, exc_val: object, exc_tb: object) -> None:
        self.close()

    def close(self) -> None:
        if self._conn is not None:
            self._conn.close()
            self._conn = None

    def init_schema(self) -> None:
        """Create all core tables and quality_log if they do not exist."""
        for table_name in ALL_TABLES:
            self.conn.execute(CORE_TABLE_DDL[table_name])

    def query_pl(self, sql: str, params: Sequence[Any] | None = None) -> pl.DataFrame:
        """Execute a SQL query and return results as a Polars DataFrame."""
        rel = self.conn.sql(sql, params=list(params) if params is not None else None)
        arrow_table = rel.to_arrow_table()
        return pl.from_arrow(arrow_table)

    def upsert_df(
        self,
        table_name: str,
        df: pl.DataFrame,
        key_columns: Sequence[str],
    ) -> int:
        """Idempotently upsert a Polars DataFrame into ``table_name``."""
        if table_name not in CORE_TABLE_DDL:
            raise ValueError(f"Unknown table: {table_name}")
        if df.is_empty():
            return 0

        key_columns = tuple(key_columns)
        deduped = df.unique(subset=list(key_columns), keep="last", maintain_order=True)
        duplicate_keys = (
            df.group_by(list(key_columns))
            .len()
            .filter(pl.col("len") > 1)
            .iter_rows(named=True)
        )
        duplicate_records = [
            (
                table_name,
                "duplicate_key_dropped",
                "|".join(str(row[column]) for column in key_columns),
                f"dropped {row['len'] - 1} duplicate row(s) during upsert",
                datetime.now(UTC),
            )
            for row in duplicate_keys
        ]
        cols = [
            row[1] for row in self.conn.execute(f"PRAGMA table_info('{table_name}')").fetchall()
        ]
        ordered = deduped.select(cols)

        view_name = f"_staging_{table_name}"
        self.conn.register(view_name, ordered.to_arrow())
        join_cond = " AND ".join(f"{table_name}.{k} = {view_name}.{k}" for k in key_columns)
        col_list = ", ".join(cols)

        self.conn.execute("BEGIN TRANSACTION")
        try:
            self.conn.execute(
                f"DELETE FROM {table_name} USING {view_name} WHERE {join_cond}"
            )
            self.conn.execute(
                f"INSERT INTO {table_name} ({col_list}) SELECT {col_list} FROM {view_name}"
            )
            if duplicate_records:
                self.conn.executemany(
                    """
                    INSERT INTO quality_log
                        (table_name, rule_name, offending_key, reason, logged_at)
                    VALUES (?, ?, ?, ?, ?)
                    """,
                    duplicate_records,
                )
            self.conn.execute("COMMIT")
        except Exception:
            self.conn.execute("ROLLBACK")
            raise
        finally:
            self.conn.unregister(view_name)

        return ordered.height

    def log_quality(
        self,
        table_name: str,
        rule_name: str,
        offending_key: str,
        reason: str,
        logged_at: datetime | None = None,
    ) -> None:
        """Append a single validation failure to ``quality_log``."""
        ts = logged_at or datetime.now(UTC)
        self.conn.execute(
            """
            INSERT INTO quality_log (table_name, rule_name, offending_key, reason, logged_at)
            VALUES (?, ?, ?, ?, ?)
            """,
            [table_name, rule_name, offending_key, reason, ts],
        )

    def log_quality_batch(self, records: pl.DataFrame) -> int:
        """Append a batch of validation failures to ``quality_log``."""
        if records.is_empty():
            return 0
        view_name = "_staging_quality_log"
        cols = ["table_name", "rule_name", "offending_key", "reason", "logged_at"]
        self.conn.register(view_name, records.select(cols).to_arrow())
        try:
            col_list = ", ".join(cols)
            self.conn.execute(
                f"INSERT INTO quality_log ({col_list}) SELECT {col_list} FROM {view_name}"
            )
        finally:
            self.conn.unregister(view_name)
        return records.height

    def as_of(
        self,
        table: PointInTimeTable,
        ts: datetime,
        *,
        security_id: str | None = None,
        series_id: str | None = None,
        index_id: str | None = None,
        metric: str | None = None,
    ) -> pl.DataFrame:
        """Query point-in-time-safe data known at ``ts``."""
        return pit_as_of(
            self,
            table,
            ts,
            security_id=security_id,
            series_id=series_id,
            index_id=index_id,
            metric=metric,
        )
