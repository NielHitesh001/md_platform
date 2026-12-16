"""Opt-in smoke checks against the live provider APIs; no credentials are stored here."""

import os
from datetime import UTC, date, datetime

import httpx
import pytest

from marketdata.adapters import FredAdapter, SecEdgarFundamentalsAdapter, TiingoAdapter
from marketdata.adapters.http import get_with_retry
from marketdata.config import MarketDataConfig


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
def test_live_fred_initial_release_matches_point_in_time_vintage() -> None:
    config = MarketDataConfig()
    assert config.fred_api_key is not None
    series_id = "CPIAUCSL"
    try:
        result = FredAdapter(config).fetch(
            [series_id], observation_start=date(2024, 1, 1), observation_end=date(2024, 3, 1)
        )
    except RuntimeError as exc:
        pytest.fail(f"Live FRED request failed: {exc}", pytrace=False)
    assert result.data.height > 0
    assert result.source == "fred"

    api_key = config.fred_api_key.get_secret_value()
    with httpx.Client(timeout=30.0) as client:
        for row in result.data.iter_rows(named=True):
            vintage_date = row["released_at"].date().isoformat()
            observation_date = row["observation_date"].isoformat()
            try:
                response = get_with_retry(
                    client,
                    f"{config.fred_base_url}/series/observations",
                    params={
                        "series_id": series_id,
                        "api_key": api_key,
                        "file_type": "json",
                        "output_type": 1,
                        "realtime_start": vintage_date,
                        "realtime_end": vintage_date,
                        "observation_start": observation_date,
                        "observation_end": observation_date,
                    },
                    max_retries=config.max_retries,
                    backoff_base_seconds=config.backoff_base_seconds,
                )
            except RuntimeError as exc:
                pytest.fail(f"Live FRED vintage request failed: {exc}", pytrace=False)
            matches = [
                observation
                for observation in response.json().get("observations", [])
                if observation.get("date") == observation_date
            ]
            assert len(matches) == 1, (
                f"FRED returned {len(matches)} observations for {series_id} "
                f"{observation_date} at initial vintage {vintage_date}"
            )
            assert float(matches[0]["value"]) == pytest.approx(row["value"])
            assert row["released_at"].hour == 23
            assert row["released_at"].minute == 59
            assert row["released_at"].second == 59


@pytest.mark.integration
@pytest.mark.skipif(not os.getenv("SEC_USER_AGENT"), reason="SEC_USER_AGENT not set")
def test_live_sec_fundamentals_use_archived_acceptance_header() -> None:
    result = SecEdgarFundamentalsAdapter().fetch(
        {"CIK0000320193:AAPL": "0000320193"},
        {"net_income": "us-gaap:NetIncomeLoss:USD"},
        forms=("10-K",),
        period_start=date(2024, 9, 28),
        period_end=date(2024, 9, 28),
    )
    assert result.source == "sec"
    assert result.data.height > 0
    assert datetime(2024, 11, 1, 10, 1, 36, tzinfo=UTC) in result.data["filed_at"].to_list()
