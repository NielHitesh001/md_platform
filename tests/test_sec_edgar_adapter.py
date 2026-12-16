"""SEC company-facts and filing-header adapter tests."""

from __future__ import annotations

from datetime import UTC, datetime

import httpx
import pytest

from marketdata.adapters import SecEdgarFundamentalsAdapter, SecSecurityMasterAdapter
from marketdata.adapters.sec_edgar_adapter import _parse_acceptance_header
from marketdata.config import MarketDataConfig

SEC_USER_AGENT = "Market Data Collection Engine tests contact=tests@example.com"
CIK = "0000320193"
ACCESSION = "0000320193-24-000123"
ACCEPTED_UTC = datetime(2024, 11, 1, 10, 1, 36, tzinfo=UTC)


def test_parse_sec_acceptance_header_uses_eastern_dst_rules() -> None:
    summer = _parse_acceptance_header(
        "<pre><ACCEPTANCE-DATETIME>20241101060136</pre>"
    )
    winter = _parse_acceptance_header(
        "&lt;ACCEPTANCE-DATETIME&gt;20241202060136"
    )

    assert summer == ACCEPTED_UTC
    assert winter == datetime(2024, 12, 2, 11, 1, 36, tzinfo=UTC)
    assert _parse_acceptance_header("<pre>no acceptance time</pre>") is None


def test_sec_fundamentals_use_archived_header_time_and_cache_accession() -> None:
    archive_paths: list[str] = []
    company_facts_url = "https://data.sec.gov/api/xbrl/companyfacts/CIK0000320193.json"
    config = MarketDataConfig(
        sec_user_agent=SEC_USER_AGENT,
        sec_archives_base_url="https://www.sec.gov/Archives/edgar/data",
    )

    def handler(request: httpx.Request) -> httpx.Response:
        assert request.headers.get("User-Agent") == SEC_USER_AGENT
        if str(request.url) == company_facts_url:
            return httpx.Response(
                200,
                json={
                    "facts": {
                        "us-gaap": {
                            "Revenues": {
                                "units": {
                                    "USD": [
                                        {
                                            "end": "2024-09-28",
                                            "val": 391_035_000_000,
                                            "accn": ACCESSION,
                                            "form": "10-K",
                                        }
                                    ]
                                }
                            },
                            "NetIncomeLoss": {
                                "units": {
                                    "USD": [
                                        {
                                            "end": "2024-09-28",
                                            "val": 93_736_000_000,
                                            "accn": ACCESSION,
                                            "form": "10-K",
                                        }
                                    ]
                                }
                            },
                        }
                    }
                },
            )
        archive_paths.append(request.url.path)
        assert request.url.path.endswith(f"{ACCESSION}-index-headers.html")
        return httpx.Response(
            200,
            text="<html><pre><ACCEPTANCE-DATETIME>20241101060136</pre></html>",
        )

    with httpx.Client(transport=httpx.MockTransport(handler)) as client:
        adapter = SecEdgarFundamentalsAdapter(
            config,
            client=client,
            sleep_fn=lambda _: None,
            clock=lambda: 1.0,
        )
        result = adapter.fetch(
            {"CIK0000320193:AAPL": CIK},
            {
                "revenue": "us-gaap:Revenues:USD",
                "net_income": "us-gaap:NetIncomeLoss:USD",
            },
        )

    assert result.data.height == 2
    assert result.data["filed_at"].to_list() == [ACCEPTED_UTC, ACCEPTED_UTC]
    assert len(archive_paths) == 1
    assert archive_paths[0] == (
        "/Archives/edgar/data/320193/000032019324000123/"
        "0000320193-24-000123-index-headers.html"
    )


def test_sec_missing_header_omits_facts_with_one_issue_per_accession() -> None:
    config = MarketDataConfig(sec_user_agent=SEC_USER_AGENT)

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/companyfacts/CIK0000320193.json"):
            return httpx.Response(
                200,
                json={
                    "facts": {
                        "us-gaap": {
                            tag: {
                                "units": {
                                    "USD": [
                                        {
                                            "end": "2024-09-28",
                                            "val": 1,
                                            "accn": ACCESSION,
                                            "form": "10-K",
                                        }
                                    ]
                                }
                            }
                            for tag in ("Revenues", "NetIncomeLoss")
                        }
                    }
                },
            )
        return httpx.Response(200, text="<html><pre>missing header</pre></html>")

    with httpx.Client(transport=httpx.MockTransport(handler)) as client:
        adapter = SecEdgarFundamentalsAdapter(
            config,
            client=client,
            sleep_fn=lambda _: None,
            clock=lambda: 1.0,
        )
        result = adapter.fetch(
            {"CIK0000320193:AAPL": CIK},
            {
                "revenue": "us-gaap:Revenues:USD",
                "net_income": "us-gaap:NetIncomeLoss:USD",
            },
        )

    assert result.data.is_empty()
    assert result.report.rows_invalid == 1
    assert result.report.issues[0].rule_name == "sec_acceptance_header_missing"


def test_sec_security_master_parses_current_ticker_file() -> None:
    config = MarketDataConfig(sec_user_agent=SEC_USER_AGENT)

    def handler(request: httpx.Request) -> httpx.Response:
        assert request.headers.get("User-Agent") == SEC_USER_AGENT
        return httpx.Response(
            200,
            json={
                "fields": ["cik", "name", "ticker", "exchange"],
                "data": [
                    [320193, "Apple Inc.", "AAPL", "Nasdaq"],
                    [789019, "Microsoft Corp.", "MSFT", "Nasdaq"],
                ],
            },
        )

    with httpx.Client(transport=httpx.MockTransport(handler)) as client:
        result = SecSecurityMasterAdapter(config, client=client).fetch(tickers=["aapl"])

    assert result.data.height == 1
    assert result.data["security_id"].to_list() == ["CIK0000320193:AAPL"]
    assert result.data["exchange"].to_list() == ["Nasdaq"]
    assert result.data["valid_to"].to_list() == [None]


def test_sec_client_requires_identifying_user_agent(monkeypatch) -> None:
    monkeypatch.delenv("SEC_USER_AGENT", raising=False)
    adapter = SecSecurityMasterAdapter(MarketDataConfig(sec_user_agent=None))
    with pytest.raises(ValueError, match="SEC_USER_AGENT"):
        adapter.fetch()
