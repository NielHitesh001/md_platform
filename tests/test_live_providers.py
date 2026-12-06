"""Opt-in smoke checks against the live provider APIs; no credentials are stored here."""

import os
from datetime import date

import pytest

from marketdata.adapters import FredAdapter, TiingoAdapter


@pytest.mark.integration
@pytest.mark.skipif(not os.getenv("TIINGO_API_KEY"), reason="TIINGO_API_KEY not set")
def test_live_tiingo_provider() -> None:
    result = TiingoAdapter().fetch(
        ["AAPL"], start_date=date(2024, 1, 2), end_date=date(2024, 1, 3)
    )
    assert result.data.height > 0
    assert result.source == "tiingo"


@pytest.mark.integration
@pytest.mark.skipif(not os.getenv("FRED_API_KEY"), reason="FRED_API_KEY not set")
def test_live_fred_provider() -> None:
    result = FredAdapter().fetch(
        ["CPIAUCSL"], start_date=date(2024, 1, 1), end_date=date(2024, 2, 1)
    )
    assert result.data.height > 0
    assert result.source == "fred"
