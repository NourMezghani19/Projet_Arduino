import uuid
from datetime import datetime, timedelta, timezone

from streaming.Validation import StreamValidator, build_validator, validate_measurement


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


def test_duplicate_event_id_rejected():
    sv = StreamValidator(max_delay_seconds=300)
    now = datetime(2026, 12, 7, 16, 0, 0, tzinfo=timezone.utc)
    msg = _valid_payload(now)

    ok1, reason1, _ = sv.validate_event(msg, now_utc=now)
    assert ok1 is True
    assert reason1 is None

    ok2, reason2, _ = sv.validate_event(msg, now_utc=now)
    assert ok2 is False
    assert reason2 == "doublon"
    assert sv.rejection_counts["doublon"] == 1


def test_rejection_counts_by_reason():
    sv = StreamValidator(max_delay_seconds=300)
    now = datetime(2026, 12, 7, 16, 0, 0, tzinfo=timezone.utc)

    bad_schema = _valid_payload(now)
    del bad_schema["station_id"]
    ok_s, reason_s, _ = sv.validate_event(bad_schema, now_utc=now)
    assert ok_s is False
    assert reason_s == "schema"

    bad_range = _valid_payload(now)
    bad_range["temperature_c"] = 120.0
    ok_p, reason_p, _ = sv.validate_event(bad_range, now_utc=now)
    assert ok_p is False
    assert reason_p == "plage"

    stale = _valid_payload(now - timedelta(seconds=301))
    ok_r, reason_r, _ = sv.validate_event(stale, now_utc=now)
    assert ok_r is False
    assert reason_r == "retard"

    assert sv.rejection_counts["schema"] == 1
    assert sv.rejection_counts["plage"] == 1
    assert sv.rejection_counts["retard"] == 1


def test_out_of_order_event_rejected():
    sv = StreamValidator(max_delay_seconds=300)
    now = datetime(2026, 12, 7, 16, 0, 0, tzinfo=timezone.utc)

    recent = _valid_payload(now)
    ok1, _, _ = sv.validate_event(recent, now_utc=now)
    assert ok1 is True

    older = _valid_payload(now - timedelta(seconds=30))  # plus ancien, même station
    ok2, reason2, errors2 = sv.validate_event(older, now_utc=now)
    assert ok2 is False
    assert reason2 == "ordre"
    assert sv.rejection_counts["ordre"] == 1

    other_station = _valid_payload(now - timedelta(seconds=30))
    other_station["station_id"] = "station-01"  # autre station : pas de conflit d'ordre
    ok3, _, _ = sv.validate_event(other_station, now_utc=now)
    assert ok3 is True


def test_seq_field_accepted():
    validator = build_validator()
    now = datetime(2026, 12, 7, 16, 0, 0, tzinfo=timezone.utc)
    payload = _valid_payload(now)
    payload["seq"] = 42
    ok, errors = validate_measurement(payload, validator, now_utc=now)
    assert ok is True, errors


def test_unknown_source_rejected():
    validator = build_validator()
    now = datetime(2026, 12, 7, 16, 0, 0, tzinfo=timezone.utc)
    payload = _valid_payload(now)
    payload["source"] = "esp32-sim"  # ancienne valeur du firmware, hors contrat
    ok, _ = validate_measurement(payload, validator, now_utc=now)
    assert ok is False
