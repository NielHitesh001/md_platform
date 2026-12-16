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
    sec_user_agent: str | None = Field(default_factory=lambda: _env_value("SEC_USER_AGENT"))
    tiingo_base_url: str = Field(default="https://api.tiingo.com")
    fred_base_url: str = Field(default="https://api.stlouisfed.org/fred")
    sec_data_base_url: str = Field(default="https://data.sec.gov")
    sec_archives_base_url: str = Field(
        default="https://www.sec.gov/Archives/edgar/data"
    )
    sec_company_tickers_url: str = Field(
        default="https://www.sec.gov/files/company_tickers_exchange.json"
    )
    max_retries: int = Field(default=5, ge=0)
    backoff_base_seconds: float = Field(default=0.5, gt=0.0)


def _env_secret(name: str) -> SecretStr | None:
    value = os.environ.get(name)
    if value is None or not value.strip():
        return None
    return SecretStr(value.strip())


def _env_value(name: str) -> str | None:
    value = os.environ.get(name)
    return value.strip() if value and value.strip() else None
