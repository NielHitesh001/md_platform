"""Parquet raw and cache file helpers."""

from __future__ import annotations

import os
import tempfile
from pathlib import Path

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
