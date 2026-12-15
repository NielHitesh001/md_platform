"""DuckDB DDL statements for all core tables and quality_log."""

from __future__ import annotations

CORE_TABLE_DDL: dict[str, str] = {
    "securities": """
        CREATE TABLE IF NOT EXISTS securities (
            security_id VARCHAR NOT NULL,
            ticker VARCHAR NOT NULL,
            exchange VARCHAR NOT NULL,
            currency VARCHAR NOT NULL,
            figi_or_isin VARCHAR,
            valid_from DATE NOT NULL,
            valid_to DATE,
            PRIMARY KEY (security_id)
        );
    """,
    "prices_daily": """
        CREATE TABLE IF NOT EXISTS prices_daily (
            security_id VARCHAR NOT NULL,
            date DATE NOT NULL,
            open DOUBLE NOT NULL,
            high DOUBLE NOT NULL,
            low DOUBLE NOT NULL,
            close DOUBLE NOT NULL,
            volume DOUBLE NOT NULL,
            adj_close DOUBLE,
            source VARCHAR NOT NULL,
            ingested_at TIMESTAMPTZ NOT NULL,
            session_close TIMESTAMPTZ,
            PRIMARY KEY (security_id, date)
        );
    """,
    "prices_daily_history": """
        CREATE TABLE IF NOT EXISTS prices_daily_history (
            security_id VARCHAR NOT NULL,
            date DATE NOT NULL,
            open DOUBLE NOT NULL,
            high DOUBLE NOT NULL,
            low DOUBLE NOT NULL,
            close DOUBLE NOT NULL,
            volume DOUBLE NOT NULL,
            adj_close DOUBLE,
            source VARCHAR NOT NULL,
            ingested_at TIMESTAMPTZ NOT NULL,
            session_close TIMESTAMPTZ,
            PRIMARY KEY (security_id, date, ingested_at)
        );
    """,
    "marketdata_events": """
        CREATE TABLE IF NOT EXISTS marketdata_events (
            event_key VARCHAR PRIMARY KEY,
            source_object_key VARCHAR NOT NULL,
            event_index UBIGINT NOT NULL,
            message_type UTINYINT NOT NULL,
            asset_class UTINYINT NOT NULL,
            flags UTINYINT NOT NULL,
            byte_order UTINYINT NOT NULL,
            instrument_id VARCHAR NOT NULL,
            venue_seq VARCHAR NOT NULL,
            partition_seq VARCHAR NOT NULL,
            exchange_ts_ns VARCHAR NOT NULL,
            ingest_ts_ns VARCHAR NOT NULL,
            payload_hex VARCHAR NOT NULL,
            ingested_at TIMESTAMPTZ NOT NULL
        );
    """,
    "prices_daily_aggregated": """
        CREATE TABLE IF NOT EXISTS prices_daily_aggregated (
            security_id VARCHAR NOT NULL,
            date DATE NOT NULL,
            open DOUBLE NOT NULL,
            high DOUBLE NOT NULL,
            low DOUBLE NOT NULL,
            close DOUBLE NOT NULL,
            volume DOUBLE NOT NULL,
            trade_count UBIGINT NOT NULL,
            vwap DOUBLE NOT NULL,
            source VARCHAR NOT NULL,
            session_open TIMESTAMPTZ NOT NULL,
            session_close TIMESTAMPTZ NOT NULL,
            is_partial BOOLEAN NOT NULL,
            PRIMARY KEY (security_id, date)
        );
    """,
    "recovery_checkpoints": """
        CREATE TABLE IF NOT EXISTS recovery_checkpoints (
            source_object_key VARCHAR PRIMARY KEY,
            last_event_index UBIGINT NOT NULL,
            events_processed UBIGINT NOT NULL,
            last_venue_seq VARCHAR NOT NULL,
            segment_sha256 VARCHAR NOT NULL,
            completed_at TIMESTAMPTZ NOT NULL
        );
    """,
    "corporate_actions": """
        CREATE TABLE IF NOT EXISTS corporate_actions (
            security_id VARCHAR NOT NULL,
            action_type VARCHAR NOT NULL CHECK (action_type IN ('split', 'dividend', 'merger')),
            ex_date DATE NOT NULL,
            value DOUBLE NOT NULL,
            source VARCHAR NOT NULL,
            PRIMARY KEY (security_id, action_type, ex_date)
        );
    """,
    "index_membership": """
        CREATE TABLE IF NOT EXISTS index_membership (
            index_id VARCHAR NOT NULL,
            security_id VARCHAR NOT NULL,
            start_date DATE NOT NULL,
            end_date DATE,
            PRIMARY KEY (index_id, security_id, start_date)
        );
    """,
    "fundamentals": """
        CREATE TABLE IF NOT EXISTS fundamentals (
            security_id VARCHAR NOT NULL,
            period_end DATE NOT NULL,
            metric VARCHAR NOT NULL,
            value DOUBLE NOT NULL,
            filed_at TIMESTAMPTZ NOT NULL,
            source VARCHAR NOT NULL,
            PRIMARY KEY (security_id, period_end, metric, filed_at)
        );
    """,
    "macro_series": """
        CREATE TABLE IF NOT EXISTS macro_series (
            series_id VARCHAR NOT NULL,
            observation_date DATE NOT NULL,
            value DOUBLE NOT NULL,
            released_at TIMESTAMPTZ NOT NULL,
            source VARCHAR NOT NULL,
            PRIMARY KEY (series_id, observation_date, released_at)
        );
    """,
    "quality_log": """
        CREATE TABLE IF NOT EXISTS quality_log (
            table_name VARCHAR NOT NULL,
            rule_name VARCHAR NOT NULL,
            offending_key VARCHAR NOT NULL,
            reason VARCHAR NOT NULL,
            logged_at TIMESTAMPTZ NOT NULL
        );
    """,
}

ALL_TABLES: tuple[str, ...] = tuple(CORE_TABLE_DDL.keys())
PUBLIC_TABLES: tuple[str, ...] = tuple(
    table_name
    for table_name in ALL_TABLES
    if table_name not in {"prices_daily_history", "recovery_checkpoints"}
)
