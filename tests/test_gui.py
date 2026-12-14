import json
from datetime import UTC, date, datetime

from marketdata.gui import records_to_jsonl


def test_records_to_jsonl_preserves_dates_nulls_and_unicode() -> None:
    output = records_to_jsonl(
        [
            {
                "security_id": "東京",
                "date": date(2026, 12, 14),
                "ingested_at": datetime(2026, 12, 14, 12, tzinfo=UTC),
                "optional": None,
            }
        ]
    )

    assert json.loads(output) == {
        "security_id": "東京",
        "date": "2026-12-14",
        "ingested_at": "2026-12-14T12:00:00+00:00",
        "optional": None,
    }


def test_records_to_jsonl_converts_non_finite_numbers_to_null() -> None:
    output = records_to_jsonl([{"value": float("nan"), "infinite": float("inf")}])

    assert json.loads(output) == {"value": None, "infinite": None}
