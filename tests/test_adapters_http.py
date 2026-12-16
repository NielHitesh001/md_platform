"""Mocked HTTP tests for TiingoAdapter and FredAdapter (no live network calls)."""

from __future__ import annotations

from datetime import UTC, date, datetime

import httpx
import pytest

from marketdata.adapters import FredAdapter, TiingoAdapter
from marketdata.adapters.http import get_with_retry
from marketdata.config import MarketDataConfig


def test_tiingo_pagination_and_429_backoff(monkeypatch) -> None:
    monkeypatch.setenv("TIINGO_API_KEY", "test-tiingo-key")
    cfg = MarketDataConfig(backoff_base_seconds=0.5, max_retries=3)

    attempts = 0
    sleep_delays: list[float] = []

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal attempts
        assert request.headers.get("Authorization") == "Token test-tiingo-key"
        attempts += 1
        if attempts <= 2:
            return httpx.Response(429, json={"detail": "rate limit"})

        offset = int(request.url.params.get("offset", "0"))
        if offset == 0:
            return httpx.Response(
                200,
                json=[
                    {
                        "date": "2024-01-02T00:00:00.000Z",
                        "open": 100.0,
                        "high": 102.0,
                        "low": 99.0,
                        "close": 101.0,
                        "volume": 1000,
                        "adjClose": 101.0,
                    },
                    {
                        "date": "2024-01-03T00:00:00.000Z",
                        "open": 101.0,
                        "high": 103.0,
                        "low": 100.0,
                        "close": 102.0,
                        "volume": 1100,
                        "adjClose": 102.0,
                    },
                ],
            )
        return httpx.Response(
            200,
            json=[
                {
                    "date": "2024-01-04T00:00:00.000Z",
                    "open": 102.0,
                    "high": 104.0,
                    "low": 101.0,
                    "close": 103.0,
                    "volume": 1200,
                    "adjClose": 103.0,
                }
            ],
        )

    client = httpx.Client(transport=httpx.MockTransport(handler))
    adapter = TiingoAdapter(cfg, client=client, sleep_fn=sleep_delays.append)
    result = adapter.fetch(
        ["AAPL"],
        start_date=date(2024, 1, 2),
        end_date=date(2024, 1, 4),
        page_size=2,
        security_id_map={"AAPL": "SEC_AAPL"},
    )

    assert sleep_delays == [0.5, 1.0]
    assert result.table_name == "prices_daily"
    assert result.data.height == 3
    assert result.data["security_id"].to_list() == ["SEC_AAPL", "SEC_AAPL", "SEC_AAPL"]
    assert result.data["close"].to_list() == [101.0, 102.0, 103.0]
    expected_close = datetime(2024, 1, 2, 21, 0, tzinfo=UTC)
    assert result.data["session_close"][0] == expected_close
    assert result.data["ingested_at"][0] == expected_close


def test_tiingo_requires_api_key(monkeypatch) -> None:
    monkeypatch.delenv("TIINGO_API_KEY", raising=False)
    adapter = TiingoAdapter(MarketDataConfig())
    with pytest.raises(ValueError, match="TIINGO_API_KEY"):
        adapter.fetch(["AAPL"], start_date=date(2024, 1, 2), end_date=date(2024, 1, 3))


def test_tiingo_encodes_ticker_and_bounds_pagination(monkeypatch) -> None:
    monkeypatch.setenv("TIINGO_API_KEY", "test-tiingo-key")
    seen_paths: list[bytes] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen_paths.append(request.url.raw_path)
        return httpx.Response(
            200,
            json=[{
                "date": "2024-01-02T00:00:00Z", "open": 1, "high": 1,
                "low": 1, "close": 1, "volume": 1, "adjClose": 1,
            }],
        )

    adapter = TiingoAdapter(
        MarketDataConfig(), client=httpx.Client(transport=httpx.MockTransport(handler))
    )
    with pytest.raises(RuntimeError, match="exceeded 2 pages"):
        adapter.fetch(
            ["BRK B"], start_date=date(2024, 1, 2), end_date=date(2024, 1, 2),
            page_size=1, max_pages=2,
        )
    assert b"BRK%20B" in seen_paths[0]
    assert len(seen_paths) == 2


def test_fred_adapter_release_timestamps_and_missing_value_logged(monkeypatch) -> None:
    monkeypatch.setenv("FRED_API_KEY", "test-fred-key")
    cfg = MarketDataConfig()

    def handler(request: httpx.Request) -> httpx.Response:
        assert request.url.path.endswith("/series/observations")
        assert request.url.params.get("output_type") == "4"
        return httpx.Response(
            200,
            json={
                "observations": [
                    {"date": "2024-01-01", "value": "308.4", "realtime_start": "2024-02-13"},
                    {"date": "2024-02-01", "value": ".", "realtime_start": "2024-03-12"},
                ]
            },
        )

    client = httpx.Client(transport=httpx.MockTransport(handler))
    adapter = FredAdapter(cfg, client=client)
    result = adapter.fetch(["CPIAUCSL"])

    assert result.table_name == "macro_series"
    assert result.data.height == 1
    assert result.data["value"].to_list() == [308.4]
    assert result.data["released_at"][0].isoformat() == "2024-02-13T23:59:59+00:00"
    assert result.report.rows_invalid == 1
    assert result.report.issues[0].rule_name == "fred_missing_value"


def test_fred_requires_api_key(monkeypatch) -> None:
    monkeypatch.delenv("FRED_API_KEY", raising=False)
    adapter = FredAdapter(MarketDataConfig())
    with pytest.raises(ValueError, match="FRED_API_KEY"):
        adapter.fetch(["CPIAUCSL"])


def test_fred_requests_initial_release_vintage(monkeypatch) -> None:
    monkeypatch.setenv("FRED_API_KEY", "secret-fred-key")

    def handler(request: httpx.Request) -> httpx.Response:
        assert request.url.params.get("output_type") == "4"
        assert request.url.params.get("realtime_start") == "1776-07-04"
        assert request.url.params.get("realtime_end") == "9999-12-31"
        return httpx.Response(
            200,
            json={
                "observations": [
                    {"date": "2024-01-01", "value": "1.0", "realtime_start": "2024-02-14"}
                ]
            },
        )

    client = httpx.Client(transport=httpx.MockTransport(handler))
    result = FredAdapter(MarketDataConfig(), client=client).fetch(["SERIES"])
    released_at = result.data["released_at"][0]
    assert released_at.isoformat() == "2024-02-14T23:59:59+00:00"


def test_fred_fallback_uses_realtime_start_end_of_day(monkeypatch) -> None:
    monkeypatch.setenv("FRED_API_KEY", "secret-fred-key")

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/series/release"):
            return httpx.Response(200, json={"releases": []})
        return httpx.Response(
            200,
            json={
                "observations": [
                    {"date": "2024-02-01", "value": "1.0", "realtime_start": "2024-02-14"}
                ]
            },
        )

    client = httpx.Client(transport=httpx.MockTransport(handler))
    result = FredAdapter(MarketDataConfig(), client=client).fetch(["SERIES"])
    assert result.data["released_at"][0].isoformat() == "2024-02-14T23:59:59+00:00"


def test_fred_fallback_uses_observation_date_end_of_day(monkeypatch) -> None:
    monkeypatch.setenv("FRED_API_KEY", "secret-fred-key")

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200, json={"observations": [{"date": "2024-02-01", "value": "1.0"}]}
        )

    client = httpx.Client(transport=httpx.MockTransport(handler))
    result = FredAdapter(MarketDataConfig(), client=client).fetch(["SERIES"])
    assert result.data.is_empty()
    assert result.report.issues[0].rule_name == "fred_missing_vintage_date"


def test_http_errors_do_not_expose_query_secrets(monkeypatch) -> None:
    monkeypatch.setenv("FRED_API_KEY", "secret-fred-key")

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/series/observations"):
            return httpx.Response(403, json={"error": "denied"})
        raise AssertionError(f"Unexpected URL path: {request.url.path}")

    client = httpx.Client(transport=httpx.MockTransport(handler))
    with pytest.raises(RuntimeError) as exc_info:
        FredAdapter(MarketDataConfig(), client=client).fetch(["SERIES"])
    assert "secret-fred-key" not in str(exc_info.value)
    assert "api_key" not in str(exc_info.value)


def test_http_retries_transient_server_failure_and_transport_error() -> None:
    attempts = 0
    delays: list[float] = []

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            return httpx.Response(503)
        if attempts == 2:
            raise httpx.ConnectError("temporary connection failure", request=request)
        return httpx.Response(200, json={"ok": True})

    client = httpx.Client(transport=httpx.MockTransport(handler))
    response = get_with_retry(
        client,
        "https://example.test/data",
        max_retries=3,
        backoff_base_seconds=0.25,
        sleep_fn=delays.append,
    )
    assert response.status_code == 200
    assert attempts == 3
    assert delays == [0.25, 0.5]
