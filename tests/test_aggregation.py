from __future__ import annotations

from datetime import UTC, date, datetime

import polars as pl

from marketdata.aggregation import AggregationConfig, aggregate_execution_events


def _tod_ns(hour: int, minute: int, second: int = 0, nanos: int = 0) -> int:
    return ((hour * 60 + minute) * 60 + second) * 1_000_000_000 + nanos


def _event(
    *,
    key: str,
    seq: int,
    day: str,
    tod_ns: int,
    price: float,
    size: int,
    byte_order: int = 1,
) -> dict[str, object]:
    order = "little" if byte_order == 1 else "big"
    payload = bytearray(24)
    payload[0:8] = seq.to_bytes(8, order)
    payload[8:16] = int(price * 1_000_000_000).to_bytes(8, order, signed=True)
    payload[16:20] = size.to_bytes(4, order)
    payload[20] = 0
    payload[21] = 3
    ingest_ns = int(datetime.fromisoformat(day).replace(tzinfo=UTC).timestamp()) * 1_000_000_000
    return {
        "event_key": key,
        "source_object_key": "capture.mdseg",
        "event_index": seq,
        "message_type": 1,
        "asset_class": 1,
        "flags": 1,
        "byte_order": byte_order,
        "instrument_id": "42",
        "venue_seq": str(seq),
        "partition_seq": str(seq),
        "exchange_ts_ns": str(tod_ns),
        "ingest_ts_ns": str(ingest_ns),
        "payload_hex": payload.hex(),
        "ingested_at": datetime.fromisoformat(day).replace(tzinfo=UTC),
    }


def test_aggregation_sorts_out_of_order_ticks_deduplicates_and_computes_vwap() -> None:
    events = pl.DataFrame(
        [
            _event(
                key="e3",
                seq=3,
                day="2024-01-03T15:00:00",
                tod_ns=_tod_ns(9, 30, 2),
                price=12,
                size=50,
            ),
            _event(
                key="e1",
                seq=1,
                day="2024-01-03T15:00:00",
                tod_ns=_tod_ns(9, 30, 1),
                price=10,
                size=100,
            ),
            _event(
                key="e2",
                seq=2,
                day="2024-01-03T15:00:00",
                tod_ns=_tod_ns(9, 30, 1, 500_000_000),
                price=11,
                size=20,
            ),
            _event(
                key="e2-replayed",
                seq=2,
                day="2024-01-03T15:00:00",
                tod_ns=_tod_ns(9, 30, 1, 500_000_000),
                price=11,
                size=20,
            ),
        ]
    )
    result = aggregate_execution_events(
        events,
        AggregationConfig(
            session_date=date(2024, 1, 3), as_of=datetime(2024, 1, 3, 16, tzinfo=UTC)
        ),
    )
    row = result.data.row(0, named=True)
    assert row["date"].isoformat() == "2024-01-03"
    assert row["open"] == 10
    assert row["high"] == 12
    assert row["low"] == 10
    assert row["close"] == 12
    assert row["volume"] == 170
    assert row["trade_count"] == 3
    assert row["vwap"] == (10 * 100 + 11 * 20 + 12 * 50) / 170
    assert row["is_partial"] is True
    assert any(issue.rule_name == "duplicate_trade_event" for issue in result.report.issues)
    assert row["session_open"] == datetime(2024, 1, 3, 14, 30, tzinfo=UTC)
    assert row["session_close"] == datetime(2024, 1, 3, 21, 0, tzinfo=UTC)


def test_aggregation_uses_exchange_calendar_early_close_and_detects_out_of_session() -> None:
    events = pl.DataFrame(
        [
            _event(
                key="after-close",
                seq=1,
                day="2024-11-29T20:00:00",
                tod_ns=_tod_ns(13, 30),
                price=100,
                size=10,
            )
        ]
    )
    result = aggregate_execution_events(
        events,
        AggregationConfig(
            session_date=date(2024, 11, 29), as_of=datetime(2024, 11, 29, 21, tzinfo=UTC)
        ),
    )
    assert result.data.is_empty()
    assert any(issue.rule_name == "execution_outside_session" for issue in result.report.issues)


def test_aggregation_supports_big_endian_records_and_custom_session() -> None:
    event = _event(
        key="big-endian",
        seq=10,
        day="2024-01-03T15:00:00",
        tod_ns=_tod_ns(9, 15),
        price=20,
        size=4,
        byte_order=2,
    )
    result = aggregate_execution_events(
        pl.DataFrame([event]),
        AggregationConfig(
            session_date=date(2024, 1, 3),
            session_open="09:00",
            session_close="17:00",
            as_of=datetime(2024, 1, 3, 23, tzinfo=UTC),
        ),
    )
    row = result.data.row(0, named=True)
    assert row["open"] == 20
    assert row["volume"] == 4
    assert row["is_partial"] is False
    assert row["session_open"] == datetime(2024, 1, 3, 14, tzinfo=UTC)
    assert row["session_close"] == datetime(2024, 1, 3, 22, tzinfo=UTC)


def test_aggregation_replay_uses_explicit_capture_session_date() -> None:
    # The capture's exchange timestamps are time-of-day values. Its recorded ingest
    # timestamp reflects a later replay run, so it cannot determine the session.
    event = _event(
        key="replayed-capture",
        seq=1,
        day="2026-12-15T15:00:00",
        tod_ns=_tod_ns(9, 30),
        price=25,
        size=8,
    )
    result = aggregate_execution_events(
        pl.DataFrame([event]),
        AggregationConfig(
            session_date=date(2024, 1, 3),
            as_of=datetime(2024, 1, 3, 16, tzinfo=UTC),
        ),
    )

    assert result.data["date"].to_list() == [date(2024, 1, 3)]
    assert result.data["volume"].to_list() == [8.0]


def test_aggregation_reports_missing_venue_sequence() -> None:
    events = pl.DataFrame(
        [
            _event(
                key="seq1",
                seq=1,
                day="2024-01-03T15:00:00",
                tod_ns=_tod_ns(9, 30),
                price=10,
                size=1,
            ),
            _event(
                key="seq3",
                seq=3,
                day="2024-01-03T15:00:00",
                tod_ns=_tod_ns(9, 31),
                price=11,
                size=1,
            ),
        ]
    )
    result = aggregate_execution_events(
        events, AggregationConfig(session_date=date(2024, 1, 3))
    )
    gaps = [issue for issue in result.report.issues if issue.rule_name == "missing_venue_sequence"]
    assert len(gaps) == 1
    assert gaps[0].offending_key == "2-2"
