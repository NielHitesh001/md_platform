# MDSEG1 Archive Format (Version 1)

MDSEG1 is a sequence of fixed-size, 128-byte canonical event envelopes. It is
used by the C++ S3 archive writer and imported by `marketdata process-s3-segment`
and `marketdata recover-s3-prefix`.

## Segment header: 16 bytes

| Offset | Size | Field | Meaning |
| ---: | ---: | --- | --- |
| 0 | 8 | Magic | ASCII `MDSEG1` followed by CR LF (`4d 44 53 45 47 31 0d 0a`) |
| 8 | 1 | Format version | `1` |
| 9 | 1 | Byte order | `1` = little-endian envelope integers; `2` = big-endian |
| 10 | 1 | Record size | `128` bytes |
| 11 | 1 | Reserved | Must be zero |
| 12 | 4 | Event count | Unsigned little-endian count, independent of envelope byte order |

The complete object size must equal `16 + event_count * 128`. Empty segments
are invalid. Version 1 currently accepts both byte-order markers in the Python
reader. The C++ producer writes the host's native representation and sets the
matching marker.

## Canonical envelope: 128 bytes

All multi-byte envelope fields use the byte order declared by the segment
header. Offsets below are relative to the start of an envelope.

| Offset | Size | Field |
| ---: | ---: | --- |
| 0 | 2 | Magic (`0x4d44`) |
| 2 | 1 | Schema version (`1`) |
| 3 | 1 | Message type |
| 4 | 1 | Asset class |
| 5 | 1 | Flags |
| 6 | 2 | Payload size (0–64 bytes) |
| 8 | 8 | Instrument ID |
| 16 | 8 | Venue sequence |
| 24 | 8 | Partition sequence |
| 32 | 8 | Exchange timestamp in nanoseconds (protocol-defined) |
| 40 | 8 | Ingest timestamp in nanoseconds (wall-clock receive time) |
| 48 | 64 | Payload bytes followed by zero padding |
| 112 | 16 | Cache-line padding; currently zero |

Defined payload structures fit within the payload region: Equity L3 events
(24 bytes), equity replaces (`EquityReplacePayload`, 40 bytes), option quotes (32 bytes), fixed-income
quotes (32 bytes), and gap notices (24 bytes). Prices use signed integer
nanounits (1e-9), not floating point. The concrete structures and enum values
are defined in `cpp/include/marketdata_hotpath.hpp`.

## Timestamp interpretation

`exchange_ts_ns` is not universally Unix epoch time. For Nasdaq ITCH, the
adapter stores the protocol's six-byte nanoseconds-since-midnight value. The
aggregator requires an explicit session date for time-of-day captures and
interprets it in the configured exchange timezone. It does not infer replay
dates from the current ingest clock. Other feeds may provide an
epoch timestamp; select `--timestamp-mode epoch_ns` only when that feed's
contract specifies Unix epoch nanoseconds. Do not infer dates for a feed without
an explicit timestamp contract.

## Validation and compatibility

The importer validates magic, version, byte order, reserved byte, record size,
event count, total length, envelope magic/schema, and payload length before
storing events. The byte-order tests use synthetic fixtures. A captured
big-endian object from a production producer has not been available for
interoperability verification. Version/layout changes require a new format or
schema version rather than silently changing these offsets.
