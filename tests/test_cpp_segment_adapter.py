from __future__ import annotations

import struct

import pytest

from marketdata.adapters.cpp_segment_adapter import CppSegmentAdapter


class FakeS3:
    def __init__(self, body: bytes) -> None:
        self.body = body

    def get_object(self, *, Bucket: str, Key: str) -> dict[str, object]:
        assert Bucket == "test-bucket"
        assert Key == "run/segment-1.mdseg"
        return {"Body": Body(self.body)}


class Body:
    def __init__(self, content: bytes) -> None:
        self.content = content

    def read(self) -> bytes:
        return self.content


def segment(envelope: bytes | None = None) -> bytes:
    record = bytearray(128)
    struct.pack_into("<HBBBBH", record, 0, 0x4D44, 1, 1, 1, 1, 24)
    struct.pack_into("<QQQQQ", record, 8, 42, 1001, 7, 1_700_000_000, 1_700_000_123)
    struct.pack_into("<QqIBBH", record, 48, 999, 12_500_000_000, 3, 0, 0, 0)
    value = envelope if envelope is not None else bytes(record)
    return b"MDSEG1\r\n" + bytes((1, 1, 128, 0)) + (1).to_bytes(4, "little") + value


def test_cpp_segment_adapter_parses_canonical_envelope() -> None:
    result = CppSegmentAdapter().fetch(FakeS3(segment()), "test-bucket", "run/segment-1.mdseg")
    assert result.table_name == "marketdata_events"
    assert result.report.rows_valid == 1
    row = result.data.row(0, named=True)
    assert row["event_key"] == "run/segment-1.mdseg#0"
    assert row["message_type"] == 1
    assert row["instrument_id"] == "42"
    assert row["venue_seq"] == "1001"
    assert row["ingest_ts_ns"] == "1700000123"
    assert row["payload_hex"].startswith("e7030000")


def test_cpp_segment_adapter_parses_big_endian_mdseg1() -> None:
    record = bytearray(128)
    struct.pack_into(">HBBBBH", record, 0, 0x4D44, 1, 1, 1, 1, 24)
    struct.pack_into(">QQQQQ", record, 8, 42, 1001, 7, 1_700_000_000, 1_700_000_123)
    payload = bytearray(24)
    payload[0:8] = (999).to_bytes(8, "big")
    payload[8:16] = (12_500_000_000).to_bytes(8, "big", signed=True)
    payload[16:20] = (3).to_bytes(4, "big")
    payload[21] = 3
    record[48:72] = payload
    body = b"MDSEG1\r\n" + bytes((1, 2, 128, 0)) + (1).to_bytes(4, "little") + record
    result = CppSegmentAdapter().fetch(FakeS3(body), "test-bucket", "run/segment-1.mdseg")
    row = result.data.row(0, named=True)
    assert row["byte_order"] == 2
    assert row["instrument_id"] == "42"
    assert row["venue_seq"] == "1001"


def test_cpp_segment_adapter_roundtrips_itch_replace_payload() -> None:
    record = bytearray(128)
    payload = bytearray(40)
    struct.pack_into("<QqIB", payload, 0, 3001, 100_000_000_000, 500, 0)
    struct.pack_into("<qIB", payload, 24, 101_000_000_000, 300, 0)
    struct.pack_into("<HBBBBH", record, 0, 0x4D44, 1, 4, 1, 0, 40)
    struct.pack_into("<QQQQQ", record, 8, 42, 2, 2, 1_001_000, 1_002_000)
    record[48:88] = payload
    body = b"MDSEG1\r\n" + bytes((1, 1, 128, 0)) + (1).to_bytes(4, "little") + record

    result = CppSegmentAdapter().fetch(FakeS3(body), "test-bucket", "run/segment-1.mdseg")
    row = result.data.row(0, named=True)
    imported = bytes.fromhex(row["payload_hex"])
    assert row["message_type"] == 4
    assert len(imported) == 40
    assert struct.unpack_from("<qI", imported, 8) == (100_000_000_000, 500)
    assert struct.unpack_from("<qI", imported, 24) == (101_000_000_000, 300)


@pytest.mark.parametrize(
    "body",
    [
        b"not a segment",
        b"MDSEG1\r\n" + bytes((1, 2, 128, 0)) + (1).to_bytes(4, "little") + bytes(128),
        segment(bytes(128)),
        b"MDSEG1\r\n" + bytes((1, 1, 128, 0)) + (2).to_bytes(4, "little") + bytes(128),
    ],
)
def test_cpp_segment_adapter_rejects_corruption(body: bytes) -> None:
    with pytest.raises(ValueError):
        CppSegmentAdapter().fetch(FakeS3(body), "test-bucket", "run/segment-1.mdseg")
