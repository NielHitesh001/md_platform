"""Parquet raw and cache file helpers."""

from __future__ import annotations

import os
import shutil
import tempfile
from pathlib import Path
from typing import Any

import polars as pl


def cache_path_for(
    parquet_dir: Path,
    source: str,
    dataset: str,
    partition: str,
) -> Path:
    """Build a deterministic Parquet cache path."""
    safe_partition = partition.replace("/", "_")
    return parquet_dir / source / dataset / f"{safe_partition}.parquet"


def write_parquet(df: pl.DataFrame, path: Path) -> Path:
    """Atomically replace a Parquet cache file after a complete write."""
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(prefix=f".{path.name}.", suffix=".tmp", dir=path.parent)
    os.close(fd)
    tmp_path = Path(tmp_name)
    try:
        df.write_parquet(tmp_path)
        os.replace(tmp_path, path)
    finally:
        tmp_path.unlink(missing_ok=True)
    return path


def read_parquet(path: Path) -> pl.DataFrame:
    """Read a Parquet file into a Polars DataFrame."""
    return pl.read_parquet(path)


def compact_prices_daily(connection: Any, output_dir: Path) -> Path:
    """Write the DuckDB ``prices_daily`` table as one file per year partition.

    The destination must not exist. Data is first written into a temporary sibling
    directory so an interrupted COPY cannot leave a partially published dataset.
    DuckDB writes one file per worker per partition, so compaction temporarily uses
    one worker and restores the connection's previous setting afterward.
    """
    output_dir = Path(output_dir)
    if output_dir.exists():
        raise FileExistsError(f"compaction destination already exists: {output_dir}")
    thread_row = connection.execute("SELECT current_setting('threads')").fetchone()
    if thread_row is None:
        raise RuntimeError("DuckDB did not return the current thread setting")
    previous_threads = int(thread_row[0])
    output_dir.parent.mkdir(parents=True, exist_ok=True)
    staging_dir = Path(
        tempfile.mkdtemp(prefix=f".{output_dir.name}.", suffix=".tmp", dir=output_dir.parent)
    )
    escaped_path = str(staging_dir).replace("'", "''")
    try:
        # Partitioned COPY owns creation of its root directory and rejects an
        # existing destination, even when it is empty.
        staging_dir.rmdir()
        connection.execute("SET threads = 1")
        connection.execute(
            f"""
            COPY (
                SELECT prices_daily.*,
                       year(prices_daily.date)::INTEGER AS _partition_year
                FROM prices_daily
                ORDER BY _partition_year, prices_daily.date, prices_daily.security_id
            ) TO '{escaped_path}'
            (FORMAT PARQUET, PARTITION_BY (_partition_year), COMPRESSION ZSTD)
            """
        )
        os.replace(staging_dir, output_dir)
    except Exception:
        shutil.rmtree(staging_dir, ignore_errors=True)
        raise
    finally:
        connection.execute(f"SET threads = {previous_threads}")
    return output_dir
