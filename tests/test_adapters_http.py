"""Mocked HTTP tests for TiingoAdapter and FredAdapter (no live network calls)."""

from __future__ import annotations

from datetime import UTC, date, datetime
from pathlib import Path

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
    assert result.data["ingested_at"][0] == datetime(2024, 1, 2, 23, 59, 59, 999999, tzinfo=UTC)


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
        if request.url.path.endswith("/series/release"):
            return httpx.Response(200, json={"releases": []})
        assert request.url.path.endswith("/series/observations")
        assert request.url.params.get("output_type") == "1"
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


def test_fred_requests_real_time_period_vintages(monkeypatch) -> None:
    monkeypatch.setenv("FRED_API_KEY", "secret-fred-key")

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/series/release"):
            return httpx.Response(200, json={"releases": []})
        assert request.url.params.get("output_type") == "1"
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


def test_fred_revision_pages_are_visible_to_as_of_queries(monkeypatch, tmp_path: Path) -> None:
    from marketdata.adapters import fred_adapter
    from marketdata.store.duckdb_store import MarketDataStore

    monkeypatch.setenv("FRED_API_KEY", "test-fred-key")
    monkeypatch.setattr(fred_adapter, "FRED_OBSERVATION_PAGE_SIZE", 1, raising=False)
    requested_offsets: list[int] = []

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/series/release"):
            return httpx.Response(200, json={"releases": []})
        if request.url.path.endswith("/series/observations"):
            # Model the documented distinction: output_type=4 returns only the
            # initial release; output_type=1 returns each real-time period.
            all_revisions = [
                {"date": "2024-01-01", "value": "10.0", "realtime_start": "2024-02-01"},
                {"date": "2024-01-01", "value": "11.0", "realtime_start": "2024-03-01"},
            ]
            revisions = (
                all_revisions
                if request.url.params.get("output_type", "1") == "1"
                else all_revisions[:1]
            )
            offset = int(request.url.params.get("offset", "0"))
            limit = int(request.url.params.get("limit", "100000"))
            requested_offsets.append(offset)
            return httpx.Response(
                200,
                json={
                    "count": len(revisions),
                    "offset": offset,
                    "limit": limit,
                    "observations": revisions[offset : offset + limit],
                },
            )
        raise AssertionError(f"Unexpected URL: {request.url}")

    client = httpx.Client(transport=httpx.MockTransport(handler))
    result = FredAdapter(MarketDataConfig(), client=client).fetch(["SERIES"])
    assert result.data.height == 2
    assert requested_offsets == [0, 1]
    assert sorted(result.data["released_at"].to_list()) == [
        datetime(2024, 2, 1, 23, 59, 59, tzinfo=UTC),
        datetime(2024, 3, 1, 23, 59, 59, tzinfo=UTC),
    ]

    with MarketDataStore(tmp_path / "fred_revisions.duckdb") as store:
        store.init_schema()
        store.upsert_df("macro_series", result.data, list(result.key_columns))
        before_revision = store.as_of(
            "macro_series", datetime(2024, 2, 15, tzinfo=UTC), series_id="SERIES"
        )
        after_revision = store.as_of(
            "macro_series", datetime(2024, 3, 15, tzinfo=UTC), series_id="SERIES"
        )

    assert before_revision["value"].to_list() == [10.0]
    assert after_revision["value"].to_list() == [11.0]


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
        if request.url.path.endswith("/series/release"):
            return httpx.Response(200, json={"releases": []})
        return httpx.Response(
            200, json={"observations": [{"date": "2024-02-01", "value": "1.0"}]}
        )

    client = httpx.Client(transport=httpx.MockTransport(handler))
    result = FredAdapter(MarketDataConfig(), client=client).fetch(["SERIES"])
    assert result.data["released_at"][0].isoformat() == "2024-02-01T23:59:59+00:00"
    assert result.data["release_timing_unknown"].to_list() == [True]
    assert result.report.issues[0].rule_name == "fred_unknown_release_timing"


def test_http_errors_do_not_expose_query_secrets(monkeypatch) -> None:
    monkeypatch.setenv("FRED_API_KEY", "secret-fred-key")

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/series/release"):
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


def test_tiingo_pagination_and_429_backoff_main_regression(monkeypatch) -> None:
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


def test_fred_adapter_release_timestamps_and_missing_value_logged_main_regression(
    monkeypatch,
) -> None:
    monkeypatch.setenv("FRED_API_KEY", "test-fred-key")
    cfg = MarketDataConfig()

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path.endswith("/series/release"):
            return httpx.Response(200, json={"releases": [{"id": 10}]})
        if path.endswith("/release/dates"):
            return httpx.Response(
                200,
                json={"release_dates": [{"date": "2024-02-13"}]},
            )
        if path.endswith("/series/observations"):
            return httpx.Response(
                200,
                json={
                    "observations": [
                        {"date": "2024-01-01", "value": "308.4", "realtime_start": "2024-02-13"},
                        {"date": "2024-02-01", "value": ".", "realtime_start": "2024-03-12"},
                    ]
                },
            )
        raise AssertionError(f"Unexpected URL: {request.url}")

    client = httpx.Client(transport=httpx.MockTransport(handler))
    adapter = FredAdapter(cfg, client=client)
    result = adapter.fetch(["CPIAUCSL"])

    assert result.table_name == "macro_series"
    assert result.data.height == 1
    assert result.data["value"].to_list() == [308.4]
    assert result.data["released_at"][0].date() == date(2024, 2, 13)
    assert result.report.rows_invalid == 1
    assert result.report.issues[0].rule_name == "fred_missing_value"


def test_fred_release_schedule_uses_1330_utc_boundary(monkeypatch) -> None:
    monkeypatch.setenv("FRED_API_KEY", "secret-fred-key")

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/series/release"):
            return httpx.Response(200, json={"releases": [{"id": 10}]})
        if request.url.path.endswith("/release/dates"):
            return httpx.Response(200, json={"release_dates": [{"date": "2024-02-13"}]})
        return httpx.Response(
            200,
            json={"observations": [{"date": "2024-02-01", "value": "1.0"}]},
        )

    client = httpx.Client(transport=httpx.MockTransport(handler))
    result = FredAdapter(MarketDataConfig(), client=client).fetch(["SERIES"])
    released_at = result.data["released_at"][0]
    assert released_at.isoformat() == "2024-02-13T13:30:00+00:00"


def test_fred_fallback_uses_observation_date_end_of_day_main_regression(monkeypatch) -> None:
    monkeypatch.setenv("FRED_API_KEY", "secret-fred-key")

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/series/release"):
            return httpx.Response(200, json={"releases": []})
        return httpx.Response(
            200, json={"observations": [{"date": "2024-02-01", "value": "1.0"}]}
        )

    client = httpx.Client(transport=httpx.MockTransport(handler))
    result = FredAdapter(MarketDataConfig(), client=client).fetch(["SERIES"])
    assert result.data["released_at"][0].isoformat() == "2024-02-01T23:59:59+00:00"


def test_http_errors_do_not_expose_query_secrets_main_regression(monkeypatch) -> None:
    monkeypatch.setenv("FRED_API_KEY", "secret-fred-key")

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/series/release"):
            return httpx.Response(403, json={"error": "denied"})
        raise AssertionError(f"Unexpected URL path: {request.url.path}")

    client = httpx.Client(transport=httpx.MockTransport(handler))
    with pytest.raises(RuntimeError) as exc_info:
        FredAdapter(MarketDataConfig(), client=client).fetch(["SERIES"])
    assert "secret-fred-key" not in str(exc_info.value)
    assert "api_key" not in str(exc_info.value)


def test_fred_no_lookahead_with_vintages_and_unknown_timing(monkeypatch, tmp_path: Path) -> None:
    from marketdata.store.duckdb_store import MarketDataStore

    monkeypatch.setenv("FRED_API_KEY", "test-fred-key")
    seen_obs_params: list[dict[str, str]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path.endswith("/series/release"):
            return httpx.Response(200, json={"releases": [{"id": 10}]})
        if path.endswith("/release/dates"):
            return httpx.Response(
                200,
                json={"release_dates": [{"date": "2024-01-11"}, {"date": "2024-02-13"}]},
            )
        if path.endswith("/series/observations"):
            seen_obs_params.append(dict(request.url.params))
            return httpx.Response(
                200,
                json={
                    "observations": [
                        {
                            "date": "2024-01-01",
                            "value": "308.4",
                            "realtime_start": "2024-02-13",
                            "realtime_end": "2024-03-11",
                        },
                        {
                            "date": "2024-01-01",
                            "value": "308.6",
                            "realtime_start": "2024-03-12",
                            "realtime_end": "9999-12-31",
                        },
                    ]
                },
            )
        raise AssertionError(f"Unexpected URL: {request.url}")

    client = httpx.Client(transport=httpx.MockTransport(handler))
    result = FredAdapter(MarketDataConfig(), client=client).fetch(["CPIAUCSL"])

    assert seen_obs_params, "expected /series/observations request"
    assert "realtime_start" in seen_obs_params[0]
    assert "realtime_end" in seen_obs_params[0]

    with MarketDataStore(tmp_path / "fred_pit.duckdb") as store:
        store.init_schema()
        store.upsert_df("macro_series", result.data, list(result.key_columns))

        # Before first real-time date (e.g. Jan 15, after Jan 11 release_date): must NOT be visible!
        jan_res = store.as_of(
            "macro_series", datetime(2024, 1, 15, 0, 0, tzinfo=UTC), series_id="CPIAUCSL"
        )
        assert jan_res.height == 0

        # After Feb 13 release, before Mar 12 revision: must return 308.4
        feb_res = store.as_of(
            "macro_series", datetime(2024, 2, 14, 0, 0, tzinfo=UTC), series_id="CPIAUCSL"
        )
        assert feb_res["value"].to_list() == [308.4]

        # After Mar 12 revision: must return 308.6
        mar_res = store.as_of(
            "macro_series", datetime(2024, 3, 13, 0, 0, tzinfo=UTC), series_id="CPIAUCSL"
        )
        assert mar_res["value"].to_list() == [308.6]


def test_fred_heuristic_only_logs_quality_issue_and_excluded_by_as_of(
    monkeypatch, tmp_path: Path
) -> None:
    from marketdata.store.duckdb_store import MarketDataStore

    monkeypatch.setenv("FRED_API_KEY", "test-fred-key")

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/series/release"):
            return httpx.Response(200, json={"releases": [{"id": 10}]})
        if request.url.path.endswith("/release/dates"):
            return httpx.Response(200, json={"release_dates": [{"date": "2024-01-11"}]})
        return httpx.Response(
            200,
            json={"observations": [{"date": "2024-01-01", "value": "308.4"}]},
        )

    client = httpx.Client(transport=httpx.MockTransport(handler))
    result = FredAdapter(MarketDataConfig(), client=client).fetch(["CPIAUCSL"])
    assert any(i.rule_name == "fred_unknown_release_timing" for i in result.report.issues)
    assert result.data["release_timing_unknown"].to_list() == [True]

    with MarketDataStore(tmp_path / "fred_unknown.duckdb") as store:
        store.init_schema()
        store.upsert_df("macro_series", result.data, list(result.key_columns))
        res = store.as_of(
            "macro_series", datetime(2025, 1, 1, 0, 0, tzinfo=UTC), series_id="CPIAUCSL"
        )
        assert res.height == 0
