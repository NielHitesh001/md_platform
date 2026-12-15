"""Importer for versioned C++ CanonicalEnvelope S3 segments."""

from __future__ import annotations

import hashlib
from datetime import UTC, datetime
from typing import Any

import polars as pl

from marketdata.adapters.base import AdapterResult, BaseAdapter, ValidationReport

SEGMENT_MAGIC = b"MDSEG1\r\n"
SEGMENT_HEADER_SIZE = 16
ENVELOPE_SIZE = 128
EVENT_SCHEMA = {
    "event_key": pl.Utf8,
    "source_object_key": pl.Utf8,
    "event_index": pl.UInt64,
    "message_type": pl.UInt8,
    "asset_class": pl.UInt8,
    "flags": pl.UInt8,
    "byte_order": pl.UInt8,
    "instrument_id": pl.Utf8,
    "venue_seq": pl.Utf8,
    "partition_seq": pl.Utf8,
    "exchange_ts_ns": pl.Utf8,
    "ingest_ts_ns": pl.Utf8,
    "payload_hex": pl.Utf8,
    "ingested_at": pl.Datetime("us", "UTC"),
}


def _uint(data: bytes, start: int, size: int, byte_order: str) -> int:
    return int.from_bytes(data[start : start + size], byte_order, signed=False)


class CppSegmentAdapter(BaseAdapter):
    """Fetch and validate an MDSEG1 object, preserving each canonical event."""

    source_name = "cpp_s3"

    def fetch(self, s3: Any, bucket: str, key: str) -> AdapterResult:
        """Download and decode one versioned segment from S3-compatible storage."""
        body = s3.get_object(Bucket=bucket, Key=key)["Body"].read()
        if len(body) < SEGMENT_HEADER_SIZE or body[:8] != SEGMENT_MAGIC:
            raise ValueError(f"S3 object {key!r} is not a supported MDSEG1 segment")
        version, endian, record_size, reserved = body[8:12]
        count = _uint(body, 12, 4, "little")
        if version != 1 or endian not in (1, 2) or record_size != ENVELOPE_SIZE or reserved != 0:
            raise ValueError("unsupported segment version, byte order, or envelope size")
        byte_order = "little" if endian == 1 else "big"
        expected_size = SEGMENT_HEADER_SIZE + count * ENVELOPE_SIZE
        if count == 0 or len(body) != expected_size:
            raise ValueError(
                f"segment size mismatch: header declares {count} events, "
                f"object has {len(body)} bytes"
            )

        now = datetime.now(UTC)
        rows: list[dict[str, str | int | datetime]] = []
        for index in range(count):
            offset = SEGMENT_HEADER_SIZE + index * ENVELOPE_SIZE
            envelope = body[offset : offset + ENVELOPE_SIZE]
            magic = _uint(envelope, 0, 2, byte_order)
            schema_version = envelope[2]
            payload_size = _uint(envelope, 6, 2, byte_order)
            if magic != 0x4D44 or schema_version != 1 or payload_size > 64:
                raise ValueError(f"invalid canonical envelope at event index {index}")
            # EquityL3Replace has a distinct 40-byte payload containing both the
            # previous and replacement level values; it is not an EquityL3Payload.
            if envelope[3] == 4 and payload_size != 40:
                raise ValueError(f"invalid EquityL3Replace payload at event index {index}")
            rows.append(
                {
                    "event_key": f"{key}#{index}",
                    "source_object_key": key,
                    "event_index": index,
                    "message_type": envelope[3],
                    "asset_class": envelope[4],
                    "flags": envelope[5],
                    "byte_order": endian,
                    "instrument_id": str(_uint(envelope, 8, 8, byte_order)),
                    "venue_seq": str(_uint(envelope, 16, 8, byte_order)),
                    "partition_seq": str(_uint(envelope, 24, 8, byte_order)),
                    "exchange_ts_ns": str(_uint(envelope, 32, 8, byte_order)),
                    "ingest_ts_ns": str(_uint(envelope, 40, 8, byte_order)),
                    "payload_hex": envelope[48 : 48 + payload_size].hex(),
                    "ingested_at": now,
                }
            )
        data = pl.DataFrame(rows, schema=EVENT_SCHEMA)
        return AdapterResult(
            table_name="marketdata_events",
            key_columns=("event_key",),
            data=data,
            source=self.source_name,
            report=ValidationReport(rows_read=count, rows_valid=count),
            metadata={
                "segment_sha256": hashlib.sha256(body).hexdigest(),
                "segment_event_count": count,
                "last_venue_seq": rows[-1]["venue_seq"],
            },
        )
