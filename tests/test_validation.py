import uuid
from datetime import datetime, timedelta, timezone

from streaming.Validation import build_validator, validate_measurement


def _valid_payload(now_utc: datetime) -> dict:
    return {
        "event_id": str(uuid.uuid4()),
        "schema_version": "1.0",
        "station_id": "station-02",
        "timestamp_utc": now_utc.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "temperature_c": 21.5,
        "humidity_pct": 50.0,
        "pressure_hpa": 1013.2,
        "pm25_ugm3": 12.0,
        "source": "synthetic",
        "quality_flag": "ok",
    }


def test_valid_measurement():
    validator = build_validator()
    now = datetime(2026, 12, 7, 16, 0, 0, tzinfo=timezone.utc)
    ok, errors = validate_measurement(_valid_payload(now), validator, now_utc=now)
    assert ok is True
    assert errors == []


def test_missing_temperature_flag():
    validator = build_validator()
    now = datetime(2026, 12, 7, 16, 0, 0, tzinfo=timezone.utc)
    payload = _valid_payload(now)
    payload["temperature_c"] = None
    payload["quality_flag"] = "missing"
    ok, errors = validate_measurement(payload, validator, now_utc=now)
    assert ok is True
    assert errors == []


def test_out_of_range_temperature():
    validator = build_validator()
    now = datetime(2026, 12, 7, 16, 0, 0, tzinfo=timezone.utc)
    payload = _valid_payload(now)
    payload["temperature_c"] = 120.0
    ok, errors = validate_measurement(payload, validator, now_utc=now)
    assert ok is False
    assert len(errors) >= 1


def test_stale_event_rejected():
    validator = build_validator()
    now = datetime(2026, 12, 7, 16, 0, 0, tzinfo=timezone.utc)
    payload = _valid_payload(now - timedelta(seconds=301))
    ok, errors = validate_measurement(payload, validator, now_utc=now, max_delay_seconds=300)
    assert ok is False
    assert any("trop ancien" in e for e in errors)