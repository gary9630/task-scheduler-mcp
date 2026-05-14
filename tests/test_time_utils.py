from datetime import timezone

import pytest

from app.time_utils import bucket_start_for, format_utc, parse_datetime_to_utc, utcnow


def test_parse_naive_datetime_as_utc():
    result = parse_datetime_to_utc("2025-01-01T00:00:00")
    assert result.tzinfo == timezone.utc
    assert format_utc(result) == "2025-01-01T00:00:00Z"


def test_parse_offset_datetime_to_utc():
    result = parse_datetime_to_utc("2025-01-01T08:30:00+08:00")
    assert format_utc(result) == "2025-01-01T00:30:00Z"


def test_parse_z_datetime_to_utc():
    result = parse_datetime_to_utc("2025-01-01T00:00:00Z")
    assert format_utc(result) == "2025-01-01T00:00:00Z"


def test_invalid_datetime_raises_value_error():
    with pytest.raises(ValueError, match="Invalid ISO-8601 datetime"):
        parse_datetime_to_utc("not-a-date")


def test_bucket_start_truncates_to_utc_hour():
    dt = parse_datetime_to_utc("2026-05-14T09:37:12+08:00")
    assert format_utc(bucket_start_for(dt)) == "2026-05-14T01:00:00Z"


def test_utcnow_is_timezone_aware():
    assert utcnow().tzinfo == timezone.utc
