"""Configuration for the local market data store."""

from __future__ import annotations

import os
from pathlib import Path

from pydantic import BaseModel, Field, SecretStr


class MarketDataConfig(BaseModel):
    """Application configuration loaded from defaults and environment variables."""

    db_path: Path = Field(default=Path("data/marketdata.duckdb"))
    parquet_dir: Path = Field(default=Path("data/parquet"))
    default_exchange: str = Field(default="XNYS")
    move_threshold: float = Field(
        default=0.25,
        gt=0.0,
        description="Single-day fractional return threshold to flag unexplained moves.",
    )
    tiingo_api_key: SecretStr | None = Field(
        default_factory=lambda: _env_secret("TIINGO_API_KEY"),
    )
    fred_api_key: SecretStr | None = Field(
        default_factory=lambda: _env_secret("FRED_API_KEY"),
    )
    tiingo_base_url: str = Field(default="https://api.tiingo.com")
    fred_base_url: str = Field(default="https://api.stlouisfed.org/fred")
    max_retries: int = Field(default=5, ge=0)
    backoff_base_seconds: float = Field(default=0.5, gt=0.0)


def _env_secret(name: str) -> SecretStr | None:
    value = os.environ.get(name)
    if value is None or not value.strip():
        return None
    return SecretStr(value.strip())
