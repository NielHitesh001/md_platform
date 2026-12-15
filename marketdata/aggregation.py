"""Deterministic trade-event aggregation into exchange-session OHLCV bars."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, date, datetime, time
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

import pandas_market_calendars as mcal
import polars as pl

from marketdata.adapters.base import AdapterResult, QualityIssue, ValidationReport

NANOSECONDS_PER_DAY = 86_400_000_000_000
PRICE_SCALE = 1_000_000_000
AGGREGATED_SCHEMA = {
    "security_id": pl.Utf8,
    "date": pl.Date,
    "open": pl.Float64,
    "high": pl.Float64,
    "low": pl.Float64,
    "close": pl.Float64,
    "volume": pl.Float64,
    "trade_count": pl.UInt64,
    "vwap": pl.Float64,
    "source": pl.Utf8,
    "session_open": pl.Datetime("us", "UTC"),
    "session_close": pl.Datetime("us", "UTC"),
    "is_partial": pl.Boolean,
}


@dataclass(frozen=True)
class AggregationConfig:
    """Session and timestamp rules required to interpret execution events."""

    venue_id: int = 1
    calendar: str = "XNYS"
    timezone: str = "America/New_York"
    timestamp_mode: str = "exchange_time_of_day_ns"
    session_date: date | None = None
    session_open: str | None = None
    session_close: str | None = None
    as_of: datetime | None = None


def _datetime_to_ns(value: datetime) -> int:
    utc_value = value.astimezone(UTC)
    delta = utc_value - datetime(1970, 1, 1, tzinfo=UTC)
    return (
        delta.days * NANOSECONDS_PER_DAY
        + delta.seconds * 1_000_000_000
        + delta.microseconds * 1_000
    )


def _ns_to_datetime(value: int) -> datetime:
    seconds, nanos = divmod(value, 1_000_000_000)
    return datetime.fromtimestamp(seconds, UTC).replace(microsecond=nanos // 1_000)


def _session_times(
    days: set[date], config: AggregationConfig, zone: ZoneInfo
) -> dict[date, tuple[int, int]]:
    if not days:
        return {}
    calendar = mcal.get_calendar(config.calendar)
    schedule = calendar.schedule(start_date=min(days).isoformat(), end_date=max(days).isoformat())
    result: dict[date, tuple[int, int]] = {}
    custom_open = time.fromisoformat(config.session_open) if config.session_open else None
    custom_close = time.fromisoformat(config.session_close) if config.session_close else None
    for index, row in schedule.iterrows():
        session_date = index.date() if hasattr(index, "date") else index
        if custom_open is not None:
            open_dt = datetime.combine(session_date, custom_open, tzinfo=zone)
            open_ns = _datetime_to_ns(open_dt)
        else:
            open_ns = int(row["market_open"].value)
        if custom_close is not None:
            close_dt = datetime.combine(session_date, custom_close, tzinfo=zone)
            close_ns = _datetime_to_ns(close_dt)
        else:
            close_ns = int(row["market_close"].value)
        result[session_date] = (open_ns, close_ns)
    return result


def aggregate_execution_events(
    events: pl.DataFrame, config: AggregationConfig = AggregationConfig()
) -> AdapterResult:
    """Build OHLCV/VWAP bars from canonical equity execution messages.

    ITCH exchange timestamps are nanoseconds since local midnight. Callers must supply
    the capture's session date so replayed data cannot inherit the current ingest date.
    """
    if config.timestamp_mode not in {"exchange_time_of_day_ns", "epoch_ns"}:
        raise ValueError("timestamp_mode must be exchange_time_of_day_ns or epoch_ns")
    try:
        zone = ZoneInfo(config.timezone)
    except ZoneInfoNotFoundError as exc:
        raise ValueError(f"unknown market timezone: {config.timezone}") from exc
    as_of = config.as_of or datetime.now(UTC)
    if as_of.tzinfo is None:
        raise ValueError("as_of must include a timezone")
    as_of_ns = _datetime_to_ns(as_of)

    issues: list[QualityIssue] = []
    trades: list[dict[str, int | str | date]] = []
    sequence_rows: list[tuple[int, str]] = []
    for row in events.iter_rows(named=True):
        try:
            seq = int(row["venue_seq"])
            instrument = str(row["instrument_id"])
            event_key = str(row["event_key"])
            sequence_rows.append((seq, event_key))
            if int(row["message_type"]) != 1:
                continue
            payload = bytes.fromhex(str(row["payload_hex"]))
            if len(payload) < 24:
                raise ValueError("equity payload shorter than 24 bytes")
            byte_order = "little" if int(row["byte_order"]) == 1 else "big"
            action = payload[21]
            if action != 3:
                continue
            price_ns = int.from_bytes(payload[8:16], byte_order, signed=True)
            size = int.from_bytes(payload[16:20], byte_order, signed=False)
            if price_ns <= 0 or size <= 0:
                raise ValueError("execution price and size must be positive")
            exchange_ns = int(row["exchange_ts_ns"])
            if config.timestamp_mode == "exchange_time_of_day_ns":
                if not 0 <= exchange_ns < NANOSECONDS_PER_DAY:
                    raise ValueError("invalid time-of-day timestamp")
                if config.session_date is None:
                    raise ValueError(
                        "session_date is required for time-of-day timestamps, including replays"
                    )
                local_midnight = datetime.combine(config.session_date, time.min, tzinfo=zone)
                timestamp_ns = _datetime_to_ns(local_midnight) + exchange_ns
            else:
                timestamp_ns = exchange_ns
            trade_time = _ns_to_datetime(timestamp_ns)
            session_date = trade_time.astimezone(zone).date()
            trades.append(
                {
                    "security_id": instrument,
                    "date": session_date,
                    "timestamp_ns": timestamp_ns,
                    "venue_seq": seq,
                    "event_key": event_key,
                    "price_ns": price_ns,
                    "size": size,
                }
            )
        except (KeyError, TypeError, ValueError, OverflowError) as exc:
            issues.append(
                QualityIssue(
                    table_name="marketdata_events",
                    rule_name="execution_event_parse",
                    offending_key=str(row.get("event_key", "unknown")),
                    reason=str(exc),
                )
            )

    unique_sequences: dict[int, str] = {}
    for sequence, event_key in sorted(sequence_rows, key=lambda item: (item[0], item[1])):
        unique_sequences.setdefault(sequence, event_key)
    ordered_sequences = sorted(unique_sequences)
    for previous, current in zip(ordered_sequences, ordered_sequences[1:], strict=False):
        if current > previous + 1:
            issues.append(
                QualityIssue(
                    table_name="marketdata_events",
                    rule_name="missing_venue_sequence",
                    offending_key=f"{previous + 1}-{current - 1}",
                    reason=f"venue {config.venue_id} sequence gap between {previous} and {current}",
                )
            )

    # A venue sequence is the stable duplicate identity. Resolve conflicting copies
    # deterministically by the exchange timestamp, then event key.
    trades.sort(
        key=lambda tick: (int(tick["timestamp_ns"]), int(tick["venue_seq"]), str(tick["event_key"]))
    )
    deduped: list[dict[str, int | str | date]] = []
    seen: set[tuple[str, int]] = set()
    for trade in trades:
        identity = (str(trade["security_id"]), int(trade["venue_seq"]))
        if identity in seen:
            issues.append(
                QualityIssue(
                    table_name="marketdata_events",
                    rule_name="duplicate_trade_event",
                    offending_key=str(trade["event_key"]),
                    reason=f"duplicate venue sequence {identity[1]} for instrument {identity[0]}",
                )
            )
            continue
        seen.add(identity)
        deduped.append(trade)

    session_by_day = _session_times({trade["date"] for trade in deduped}, config, zone)
    grouped: dict[tuple[str, date], list[dict[str, int | str | date]]] = {}
    for trade in deduped:
        session = session_by_day.get(trade["date"])
        timestamp_ns = int(trade["timestamp_ns"])
        if session is None or not session[0] <= timestamp_ns <= session[1]:
            issues.append(
                QualityIssue(
                    table_name="marketdata_events",
                    rule_name="execution_outside_session",
                    offending_key=str(trade["event_key"]),
                    reason=f"execution is outside configured {config.calendar} session",
                )
            )
            continue
        key = (str(trade["security_id"]), trade["date"])
        grouped.setdefault(key, []).append(trade)

    bars: list[dict[str, object]] = []
    for (security_id, session_date), ticks in sorted(grouped.items()):
        ticks.sort(
            key=lambda tick: (
                int(tick["timestamp_ns"]),
                int(tick["venue_seq"]),
                str(tick["event_key"]),
            )
        )
        prices = [int(tick["price_ns"]) / PRICE_SCALE for tick in ticks]
        sizes = [int(tick["size"]) for tick in ticks]
        session_open_ns, session_close_ns = session_by_day[session_date]
        bars.append(
            {
                "security_id": security_id,
                "date": session_date,
                "open": prices[0],
                "high": max(prices),
                "low": min(prices),
                "close": prices[-1],
                "volume": float(sum(sizes)),
                "trade_count": len(ticks),
                "vwap": sum(price * size for price, size in zip(prices, sizes, strict=True))
                / sum(sizes),
                "source": "cpp_execution",
                "session_open": _ns_to_datetime(session_open_ns),
                "session_close": _ns_to_datetime(session_close_ns),
                "is_partial": as_of_ns < session_close_ns,
            }
        )

    data = (
        pl.DataFrame(bars, schema=AGGREGATED_SCHEMA)
        if bars
        else pl.DataFrame(schema=AGGREGATED_SCHEMA)
    )
    return AdapterResult(
        table_name="prices_daily_aggregated",
        key_columns=("security_id", "date"),
        data=data,
        source="cpp_execution",
        report=ValidationReport(
            rows_read=len(trades), rows_valid=data.height, rows_invalid=len(issues), issues=issues
        ),
    )
