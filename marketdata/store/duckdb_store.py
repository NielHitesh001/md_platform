"""DuckDB connection manager and idempotent store operations."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import duckdb
import polars as pl

from marketdata.config import MarketDataConfig
from marketdata.schema import ALL_TABLES, CORE_TABLE_DDL
from marketdata.store.parquet_cache import compact_prices_daily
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
        self.conn.execute(
            "ALTER TABLE marketdata_events ADD COLUMN IF NOT EXISTS byte_order UTINYINT DEFAULT 1"
        )
        self.conn.execute(
            "ALTER TABLE prices_daily ADD COLUMN IF NOT EXISTS session_close TIMESTAMPTZ"
        )
        self.conn.execute(
            "ALTER TABLE prices_daily_history ADD COLUMN IF NOT EXISTS session_close TIMESTAMPTZ"
        )
        self._migrate_prices_daily_history()

    def _migrate_prices_daily_history(self) -> None:
        """Copy existing current price rows into the as-of revision table."""
        self.conn.execute(
            """
            INSERT INTO prices_daily_history (
                security_id, date, open, high, low, close, volume, adj_close, source,
                ingested_at, session_close
            )
            SELECT p.security_id, p.date, p.open, p.high, p.low, p.close,
                   p.volume, p.adj_close, p.source, p.ingested_at, p.session_close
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

        key_columns = tuple(key_columns)
        deduped = df.unique(subset=list(key_columns), keep="last", maintain_order=True)
        duplicate_keys = (
            df.group_by(list(key_columns)).len().filter(pl.col("len") > 1).iter_rows(named=True)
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
        for column in cols:
            if column not in deduped.columns:
                if (
                    table_name in {"prices_daily", "prices_daily_history"}
                    and column == "session_close"
                ):
                    deduped = deduped.with_columns(
                        pl.lit(None, dtype=pl.Datetime("us", "UTC")).alias(column)
                    )
                else:
                    raise ValueError(f"Missing required column '{column}' for table {table_name}")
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
                self.conn.execute(f"DELETE FROM {table_name} USING {view_name} WHERE {join_cond}")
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

    def upsert_security_master_snapshot(
        self,
        df: pl.DataFrame,
        *,
        close_missing: bool = False,
    ) -> int:
        """Apply a current SEC listing snapshot while retaining first-seen dates.

        A full refresh can close SEC-derived rows absent from the new snapshot.
        Partial ticker refreshes leave unrelated listings untouched.
        """
        if df.is_empty():
            raise ValueError("refusing to apply an empty SEC security-master snapshot")
        required = [
            "security_id", "ticker", "exchange", "currency", "figi_or_isin",
            "valid_from", "valid_to",
        ]
        incoming = df.select(required).unique(subset=["security_id"], keep="last")
        if incoming.filter(~pl.col("security_id").str.starts_with("CIK")).height:
            raise ValueError("SEC security IDs must use the CIK-prefixed namespace")
        snapshot_date = incoming["valid_from"].max()
        if snapshot_date is None:
            raise ValueError("SEC snapshot is missing its observation date")
        view_name = "_staging_sec_securities"
        self.conn.register(view_name, incoming.to_arrow())
        self.conn.execute("BEGIN TRANSACTION")
        try:
            if close_missing:
                self.conn.execute(
                    f"""
                    UPDATE securities AS current_row
                    SET valid_to = ?
                    WHERE current_row.security_id LIKE 'CIK%'
                      AND current_row.valid_to IS NULL
                      AND NOT EXISTS (
                          SELECT 1 FROM {view_name} AS incoming
                          WHERE incoming.security_id = current_row.security_id
                      )
                    """,
                    [snapshot_date - timedelta(days=1)],
                )
            self.conn.execute(
                f"""
                UPDATE securities AS current_row
                SET ticker = incoming.ticker,
                    exchange = incoming.exchange,
                    currency = incoming.currency,
                    figi_or_isin = incoming.figi_or_isin,
                    valid_to = NULL
                FROM {view_name} AS incoming
                WHERE current_row.security_id = incoming.security_id
                """
            )
            self.conn.execute(
                f"""
                INSERT INTO securities ({', '.join(required)})
                SELECT {', '.join(f'incoming.{column}' for column in required)}
                FROM {view_name} AS incoming
                WHERE NOT EXISTS (
                    SELECT 1 FROM securities AS current_row
                    WHERE current_row.security_id = incoming.security_id
                )
                """
            )
            self.conn.execute("COMMIT")
        except Exception:
            self.conn.execute("ROLLBACK")
            raise
        finally:
            self.conn.unregister(view_name)
        return incoming.height

    def _upsert_prices_daily_with_history(
        self,
        view_name: str,
        cols: Sequence[str],
        col_list: str,
    ) -> None:
        """Preserve the first availability time and retain changed row revisions."""
        staging_cols = ", ".join(f"s.{column}" for column in cols)
        current_cols = ", ".join(f"p.{column}" for column in cols)
        changed = (
            "p.open IS DISTINCT FROM s.open "
            "OR p.high IS DISTINCT FROM s.high "
            "OR p.low IS DISTINCT FROM s.low "
            "OR p.close IS DISTINCT FROM s.close "
            "OR p.volume IS DISTINCT FROM s.volume "
            "OR p.adj_close IS DISTINCT FROM s.adj_close "
            "OR p.session_close IS DISTINCT FROM s.session_close "
            "OR p.source IS DISTINCT FROM s.source"
        )
        self.conn.execute(
            f"""
            INSERT INTO prices_daily_history ({col_list})
            SELECT {current_cols}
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
        self.conn.execute(
            f"""
            INSERT OR REPLACE INTO prices_daily_history ({col_list})
            SELECT {staging_cols}
            FROM {view_name} s
            LEFT JOIN prices_daily p
              ON p.security_id = s.security_id AND p.date = s.date
            WHERE p.security_id IS NULL OR ({changed})
            """
        )
        self.conn.execute(
            f"""
            DELETE FROM prices_daily p
            USING {view_name} s
            WHERE p.security_id = s.security_id
              AND p.date = s.date
              AND ({changed})
            """
        )
        self.conn.execute(
            f"""
            INSERT INTO prices_daily ({col_list})
            SELECT {staging_cols}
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

    def save_recovery_checkpoint(
        self,
        source_object_key: str,
        *,
        last_event_index: int,
        events_processed: int,
        last_venue_seq: str,
        segment_sha256: str,
        completed_at: datetime | None = None,
    ) -> None:
        """Commit the completed immutable source segment as an idempotent checkpoint."""
        self.conn.execute(
            """
            INSERT OR REPLACE INTO recovery_checkpoints (
                source_object_key, last_event_index, events_processed, last_venue_seq,
                segment_sha256, completed_at
            ) VALUES (?, ?, ?, ?, ?, ?)
            """,
            [
                source_object_key,
                last_event_index,
                events_processed,
                last_venue_seq,
                segment_sha256,
                completed_at or datetime.now(UTC),
            ],
        )

    def get_recovery_checkpoint(self, source_object_key: str) -> dict[str, Any] | None:
        """Return a completed segment checkpoint, if one exists."""
        result = self.conn.execute(
            """
            SELECT source_object_key, last_event_index, events_processed, last_venue_seq,
                   segment_sha256, completed_at
            FROM recovery_checkpoints WHERE source_object_key = ?
            """,
            [source_object_key],
        ).fetchone()
        if result is None:
            return None
        columns = [
            "source_object_key",
            "last_event_index",
            "events_processed",
            "last_venue_seq",
            "segment_sha256",
            "completed_at",
        ]
        return dict(zip(columns, result, strict=True))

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

    def compact_prices_daily(self, output_dir: Path | str) -> Path:
        """Export current daily prices into year-partitioned Parquet files."""
        return compact_prices_daily(self.conn, Path(output_dir))
