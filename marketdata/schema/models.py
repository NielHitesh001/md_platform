"""Pydantic schemas representing canonical rows for each core table."""

from __future__ import annotations

from datetime import date, datetime
from typing import Literal

from pydantic import BaseModel, Field


class SecurityRow(BaseModel):
    security_id: str
    ticker: str
    exchange: str
    currency: str
    figi_or_isin: str | None = None
    valid_from: date
    valid_to: date | None = None


class PriceDailyRow(BaseModel):
    security_id: str
    date: date
    open: float
    high: float
    low: float
    close: float
    volume: float
    adj_close: float | None = None
    source: str
    ingested_at: datetime


class CorporateActionRow(BaseModel):
    security_id: str
    action_type: Literal["split", "dividend", "merger"]
    ex_date: date
    value: float
    source: str


class IndexMembershipRow(BaseModel):
    index_id: str
    security_id: str
    start_date: date
    end_date: date | None = None


class FundamentalRow(BaseModel):
    security_id: str
    period_end: date
    metric: str
    value: float
    filed_at: datetime = Field(description="UTC publication/filing timestamp")
    source: str


class MacroSeriesRow(BaseModel):
    series_id: str
    observation_date: date
    value: float
    released_at: datetime = Field(description="UTC release timestamp")
    source: str
