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
        macro_cols = {
            row[1] for row in self.conn.execute("PRAGMA table_info('macro_series')").fetchall()
        }
        if "release_timing_unknown" not in macro_cols:
            self.conn.execute(
                "ALTER TABLE macro_series "
                "ADD COLUMN release_timing_unknown BOOLEAN DEFAULT FALSE"
            )
        self._migrate_prices_daily_history()

    def _migrate_prices_daily_history(self) -> None:
        """Backfill prices_daily_history from existing prices_daily rows if missing."""
        self.conn.execute(
            """
            INSERT INTO prices_daily_history (
                security_id, date, open, high, low, close, volume, adj_close, source, ingested_at
            )
            SELECT p.security_id, p.date, p.open, p.high, p.low, p.close,
                   p.volume, p.adj_close, p.source, p.ingested_at
            FROM prices_daily p
            LEFT JOIN prices_daily_history h
              ON p.security_id = h.security_id
             AND p.date = h.date
             AND p.ingested_at = h.ingested_at
            WHERE h.security_id IS NULL
            """
        )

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

        deduped = df.unique(subset=list(key_columns), keep="last", maintain_order=True)
        if table_name == "macro_series" and "release_timing_unknown" not in deduped.columns:
            deduped = deduped.with_columns(pl.lit(False).alias("release_timing_unknown"))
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
            if table_name == "prices_daily":
                self._upsert_prices_daily_with_history(view_name, cols, col_list)
            else:
                self.conn.execute(
                    f"DELETE FROM {table_name} USING {view_name} WHERE {join_cond}"
                )
                self.conn.execute(
                    f"INSERT INTO {table_name} ({col_list}) SELECT {col_list} FROM {view_name}"
                )
            self.conn.execute("COMMIT")
        except Exception:
            self.conn.execute("ROLLBACK")
            raise
        finally:
            self.conn.unregister(view_name)

        return ordered.height

    def _upsert_prices_daily_with_history(
        self,
        view_name: str,
        cols: Sequence[str],
        col_list: str,
    ) -> None:
        """Preserve first-seen ingested_at for identical rows and archive revisions."""
        s_cols = ", ".join(f"s.{c}" for c in cols)
        p_cols = ", ".join(f"p.{c}" for c in cols)
        changed_cond = (
            "p.open IS DISTINCT FROM s.open "
            "OR p.high IS DISTINCT FROM s.high "
            "OR p.low IS DISTINCT FROM s.low "
            "OR p.close IS DISTINCT FROM s.close "
            "OR p.volume IS DISTINCT FROM s.volume "
            "OR p.adj_close IS DISTINCT FROM s.adj_close "
            "OR p.source IS DISTINCT FROM s.source"
        )
        # Ensure any pre-existing prices_daily row is recorded in history before modification.
        self.conn.execute(
            f"""
            INSERT INTO prices_daily_history ({col_list})
            SELECT {p_cols}
            FROM prices_daily p
            JOIN {view_name} s
              ON p.security_id = s.security_id AND p.date = s.date
            LEFT JOIN prices_daily_history h
              ON p.security_id = h.security_id
             AND p.date = h.date
             AND p.ingested_at = h.ingested_at
            WHERE h.security_id IS NULL
            """
        )
        # Record new or changed rows in history.
        self.conn.execute(
            f"""
            INSERT OR REPLACE INTO prices_daily_history ({col_list})
            SELECT {s_cols}
            FROM {view_name} s
            LEFT JOIN prices_daily p
              ON p.security_id = s.security_id AND p.date = s.date
            WHERE p.security_id IS NULL OR ({changed_cond})
            """
        )
        # Delete only changed rows from prices_daily; identical rows keep original ingested_at.
        self.conn.execute(
            f"""
            DELETE FROM prices_daily p
            USING {view_name} s
            WHERE p.security_id = s.security_id
              AND p.date = s.date
              AND ({changed_cond})
            """
        )
        # Insert new or replaced rows into prices_daily.
        self.conn.execute(
            f"""
            INSERT INTO prices_daily ({col_list})
            SELECT {s_cols}
            FROM {view_name} s
            LEFT JOIN prices_daily p
              ON p.security_id = s.security_id AND p.date = s.date
            WHERE p.security_id IS NULL
            """
        )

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
