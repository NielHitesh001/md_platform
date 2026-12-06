"""Parquet raw and cache file helpers."""

from __future__ import annotations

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
    """Write a Polars DataFrame to Parquet, creating parent directories."""
    path.parent.mkdir(parents=True, exist_ok=True)
    df.write_parquet(path)
    return path


def read_parquet(path: Path) -> pl.DataFrame:
    """Read a Parquet file into a Polars DataFrame."""
    return pl.read_parquet(path)
