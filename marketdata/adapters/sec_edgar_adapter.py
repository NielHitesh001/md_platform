"""SEC EDGAR company-master and XBRL company-facts adapters."""

from __future__ import annotations

import re
import time
from collections.abc import Callable, Mapping
from datetime import UTC, date, datetime
from typing import Any
from zoneinfo import ZoneInfo

import httpx
import polars as pl

from marketdata.adapters.base import AdapterResult, BaseAdapter, QualityIssue, ValidationReport
from marketdata.adapters.http import get_with_retry
from marketdata.config import MarketDataConfig

SECURITIES_SCHEMA: dict[str, pl.DataType] = {
    "security_id": pl.Utf8,
    "ticker": pl.Utf8,
    "exchange": pl.Utf8,
    "currency": pl.Utf8,
    "figi_or_isin": pl.Utf8,
    "valid_from": pl.Date,
    "valid_to": pl.Date,
}

FUNDAMENTALS_SCHEMA: dict[str, pl.DataType] = {
    "security_id": pl.Utf8,
    "period_end": pl.Date,
    "metric": pl.Utf8,
    "value": pl.Float64,
    "filed_at": pl.Datetime("us", "UTC"),
    "source": pl.Utf8,
}


def _normalize_cik(raw: object) -> str:
    text = str(raw).strip().upper()
    if text.startswith("CIK"):
        text = text[3:]
    if not text.isdigit() or len(text) > 10:
        raise ValueError(f"invalid SEC CIK: {raw!r}")
    return text.zfill(10)


_ACCEPTANCE_HEADER_PATTERN = re.compile(
    r"(?:<|&lt;)ACCEPTANCE-DATETIME(?:>|&gt;)\s*(\d{14})",
    re.IGNORECASE,
)
_ACCESSION_PATTERN = re.compile(r"\d{10}-\d{2}-\d{6}")


def _parse_acceptance_header(raw_text: str) -> datetime | None:
    """Parse the SEC submission header's Eastern local acceptance time as UTC."""
    match = _ACCEPTANCE_HEADER_PATTERN.search(raw_text)
    if match is None:
        return None
    try:
        accepted_local = datetime.strptime(match.group(1), "%Y%m%d%H%M%S").replace(
            tzinfo=ZoneInfo("America/New_York")
        )
    except ValueError:
        return None
    return accepted_local.astimezone(UTC)


def _filing_header_url(config: MarketDataConfig, cik: str, accession: str) -> str:
    if _ACCESSION_PATTERN.fullmatch(accession) is None:
        raise ValueError(f"invalid SEC accession number: {accession!r}")
    directory_cik = str(int(cik))
    accession_directory = accession.replace("-", "")
    return (
        f"{config.sec_archives_base_url.rstrip('/')}/{directory_cik}/"
        f"{accession_directory}/{accession}-index-headers.html"
    )


class _SecHttpClient:
    """Declared-user-agent HTTP client with SEC fair-access pacing."""

    def __init__(
        self,
        config: MarketDataConfig,
        *,
        client: httpx.Client | None,
        sleep_fn: Callable[[float], None],
        clock: Callable[[], float],
    ) -> None:
        self.config = config
        self._client = client
        self._owns_client = client is None
        self._sleep_fn = sleep_fn
        self._clock = clock
        self._last_request_at: float | None = None

    def close(self) -> None:
        if self._owns_client and self._client is not None:
            self._client.close()

    def _get_response(self, url: str) -> httpx.Response:
        user_agent = self.config.sec_user_agent
        if not user_agent:
            raise ValueError(
                "SEC_USER_AGENT is required; configure an identifying application name "
                "and contact address"
            )
        if self._client is None:
            self._client = httpx.Client(timeout=30.0)
        if self._last_request_at is not None:
            remaining = 0.11 - (self._clock() - self._last_request_at)
            if remaining > 0:
                self._sleep_fn(remaining)
        response = get_with_retry(
            self._client,
            url,
            headers={"User-Agent": user_agent, "Accept-Encoding": "gzip, deflate"},
            max_retries=self.config.max_retries,
            backoff_base_seconds=self.config.backoff_base_seconds,
            sleep_fn=self._sleep_fn,
        )
        self._last_request_at = self._clock()
        return response

    def get_text(self, url: str) -> str:
        return self._get_response(url).text

    def get_json(self, url: str) -> dict[str, Any]:
        response = self._get_response(url)
        payload = response.json()
        if not isinstance(payload, dict):
            raise RuntimeError("SEC returned a JSON response with an unexpected shape")
        return payload


class SecSecurityMasterAdapter(BaseAdapter):
    """Fetch current SEC ticker, exchange, and CIK associations."""

    source_name = "sec"

    def __init__(
        self,
        config: MarketDataConfig | None = None,
        *,
        client: httpx.Client | None = None,
        sleep_fn: Callable[[float], None] = time.sleep,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self.config = config or MarketDataConfig()
        self._client = client
        self._sleep_fn = sleep_fn
        self._clock = clock

    def fetch(self, *, tickers: list[str] | None = None) -> AdapterResult:
        """Return current listed-company rows, optionally limited to ticker symbols.

        A security identifier is derived from the SEC CIK and ticker because the
        SEC directory identifies reporting entities, not individual share-class IDs.
        The result is a current snapshot; it does not infer listing start/end dates.
        """
        http = _SecHttpClient(
            self.config,
            client=self._client,
            sleep_fn=self._sleep_fn,
            clock=self._clock,
        )
        try:
            payload = http.get_json(self.config.sec_company_tickers_url)
        finally:
            http.close()

        requested = {ticker.strip().upper() for ticker in tickers or [] if ticker.strip()}
        if isinstance(payload.get("data"), list) and isinstance(payload.get("fields"), list):
            field_names = payload["fields"]
            entries = [dict(zip(field_names, row, strict=False)) for row in payload["data"]]
        else:
            entries = [item for item in payload.values() if isinstance(item, dict)]
        rows: list[dict[str, object]] = []
        issues: list[QualityIssue] = []
        rows_read = 0
        snapshot_date = datetime.now(UTC).date()
        for entry in entries:
            rows_read += 1
            try:
                ticker = str(entry["ticker"]).strip().upper()
                cik = _normalize_cik(entry.get("cik_str", entry.get("cik")))
                exchange = str(entry.get("exchange") or "").strip()
                if not ticker or not exchange:
                    raise ValueError("SEC ticker record is missing ticker or exchange")
                if requested and ticker not in requested:
                    continue
                rows.append(
                    {
                        "security_id": f"CIK{cik}:{ticker}",
                        "ticker": ticker,
                        "exchange": exchange,
                        "currency": "USD",
                        "figi_or_isin": None,
                        "valid_from": snapshot_date,
                        "valid_to": None,
                    }
                )
            except (KeyError, TypeError, ValueError) as exc:
                issues.append(
                    QualityIssue(
                        table_name="securities",
                        rule_name="sec_company_parse",
                        offending_key=str(entry.get("ticker", "unknown")),
                        reason=str(exc),
                    )
                )
        df = pl.DataFrame(rows, schema=SECURITIES_SCHEMA) if rows else pl.DataFrame(
            schema=SECURITIES_SCHEMA
        )
        return AdapterResult(
            table_name="securities",
            key_columns=("security_id",),
            data=df,
            source=self.source_name,
            report=ValidationReport(
                rows_read=rows_read,
                rows_valid=len(rows),
                rows_invalid=len(issues),
                issues=issues,
            ),
            metadata={"snapshot_date": snapshot_date.isoformat()},
        )


class SecEdgarFundamentalsAdapter(BaseAdapter):
    """Fetch mapped standard-taxonomy XBRL facts with filing-header acceptance times.

    ``securities`` maps canonical security IDs to CIKs. ``metrics`` maps canonical
    metric names to ``taxonomy:tag[:unit]`` specifications, for example
    ``{"revenue": "us-gaap:RevenueFromContractWithCustomerExcludingAssessedTax:USD"}``.
    Filing header timestamps are interpreted in America/New_York and converted to
    UTC. Facts without a parseable header timestamp are reported and omitted.
    """

    source_name = "sec"
    default_forms = ("10-K", "10-Q", "20-F", "40-F")

    def __init__(
        self,
        config: MarketDataConfig | None = None,
        *,
        client: httpx.Client | None = None,
        sleep_fn: Callable[[float], None] = time.sleep,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self.config = config or MarketDataConfig()
        self._client = client
        self._sleep_fn = sleep_fn
        self._clock = clock

    def fetch(
        self,
        securities: Mapping[str, str],
        metrics: Mapping[str, str],
        *,
        forms: tuple[str, ...] = default_forms,
        period_start: date | None = None,
        period_end: date | None = None,
    ) -> AdapterResult:
        """Fetch SEC company facts into canonical ``fundamentals`` rows."""
        if not securities:
            raise ValueError("at least one security_id to CIK mapping is required")
        if not metrics:
            raise ValueError("at least one metric-to-XBRL-concept mapping is required")
        if period_start and period_end and period_start > period_end:
            raise ValueError("period_start must be on or before period_end")

        concepts: dict[str, tuple[str, str, str | None]] = {}
        for metric, spec in metrics.items():
            parts = spec.split(":")
            if len(parts) not in (2, 3) or not all(parts[:2]):
                raise ValueError(
                    f"invalid SEC metric concept {spec!r}; expected taxonomy:tag[:unit]"
                )
            concepts[metric] = (parts[0], parts[1], parts[2] if len(parts) == 3 else None)

        http = _SecHttpClient(
            self.config,
            client=self._client,
            sleep_fn=self._sleep_fn,
            clock=self._clock,
        )
        rows: list[dict[str, object]] = []
        issues: list[QualityIssue] = []
        rows_read = 0
        acceptance_cache: dict[str, tuple[datetime | None, str | None]] = {}
        reported_acceptance_issues: set[tuple[str, str]] = set()
        try:
            for security_id, raw_cik in securities.items():
                cik = _normalize_cik(raw_cik)
                prefix = self.config.sec_data_base_url.rstrip("/")
                facts_payload = http.get_json(f"{prefix}/api/xbrl/companyfacts/CIK{cik}.json")
                all_facts = facts_payload.get("facts", {})
                for metric, (taxonomy, tag, selected_unit) in concepts.items():
                    concept = all_facts.get(taxonomy, {}).get(tag)
                    if not isinstance(concept, dict):
                        issues.append(
                            QualityIssue(
                                table_name="fundamentals",
                                rule_name="sec_concept_missing",
                                offending_key=f"{security_id}|{taxonomy}:{tag}",
                                reason="concept is not present in SEC company facts",
                            )
                        )
                        continue
                    unit_facts = concept.get("units", {})
                    if selected_unit is None:
                        if "USD" in unit_facts:
                            selected_unit = "USD"
                        elif len(unit_facts) == 1:
                            selected_unit = next(iter(unit_facts))
                        else:
                            issues.append(
                                QualityIssue(
                                    table_name="fundamentals",
                                    rule_name="sec_unit_ambiguous",
                                    offending_key=f"{security_id}|{taxonomy}:{tag}",
                                    reason="specify a unit in the metric mapping; available units: "
                                    + ",".join(sorted(unit_facts)),
                                )
                            )
                            continue
                    facts = unit_facts.get(selected_unit, [])
                    for fact in facts:
                        rows_read += 1
                        try:
                            form = str(fact.get("form", ""))
                            accession = str(fact.get("accn", ""))
                            if form not in forms or not accession:
                                continue
                            fact_end = date.fromisoformat(str(fact["end"]))
                            if period_start and fact_end < period_start:
                                continue
                            if period_end and fact_end > period_end:
                                continue
                            if accession not in acceptance_cache:
                                try:
                                    header_text = http.get_text(
                                        _filing_header_url(self.config, cik, accession)
                                    )
                                except RuntimeError as exc:
                                    acceptance_cache[accession] = (None, str(exc))
                                else:
                                    accepted_at = _parse_acceptance_header(header_text)
                                    reason = (
                                        None
                                        if accepted_at is not None
                                        else "SEC filing header did not include a parseable "
                                        "ACCEPTANCE-DATETIME"
                                    )
                                    acceptance_cache[accession] = (accepted_at, reason)
                            accepted_at, acceptance_error = acceptance_cache[accession]
                            if accepted_at is None:
                                issue_key = (security_id, accession)
                                if issue_key not in reported_acceptance_issues:
                                    issues.append(
                                        QualityIssue(
                                            table_name="fundamentals",
                                            rule_name="sec_acceptance_header_missing",
                                            offending_key=f"{security_id}|{accession}",
                                            reason=acceptance_error
                                            or "SEC acceptance time is missing",
                                        )
                                    )
                                    reported_acceptance_issues.add(issue_key)
                                continue
                            value = float(fact["val"])
                            if not (float("-inf") < value < float("inf")):
                                raise ValueError("fact value is not finite")
                            rows.append(
                                {
                                    "security_id": security_id,
                                    "period_end": fact_end,
                                    "metric": metric,
                                    "value": value,
                                    "filed_at": accepted_at,
                                    "source": self.source_name,
                                }
                            )
                        except (KeyError, TypeError, ValueError) as exc:
                            issues.append(
                                QualityIssue(
                                    table_name="fundamentals",
                                    rule_name="sec_fact_parse",
                                    offending_key=(
                                        f"{security_id}|{metric}|{fact.get('accn', 'unknown')}"
                                    ),
                                    reason=str(exc),
                                )
                            )
        finally:
            http.close()

        df = pl.DataFrame(rows, schema=FUNDAMENTALS_SCHEMA) if rows else pl.DataFrame(
            schema=FUNDAMENTALS_SCHEMA
        )
        if not df.is_empty():
            df = df.unique(
                subset=["security_id", "period_end", "metric", "filed_at"],
                keep="last",
                maintain_order=True,
            ).sort(["security_id", "period_end", "metric", "filed_at"])
        return AdapterResult(
            table_name="fundamentals",
            key_columns=("security_id", "period_end", "metric", "filed_at"),
            data=df,
            source=self.source_name,
            report=ValidationReport(
                rows_read=rows_read,
                rows_valid=df.height,
                rows_invalid=len(issues),
                issues=issues,
            ),
            metadata={"taxonomy_concepts": len(concepts), "forms": list(forms)},
        )
