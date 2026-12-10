import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "ml"))
from publish_alerts import Detector


def event(i, temp=20.0):
    return {"event_id": str(i), "station_id": "station_01",
            "timestamp_utc": f"2026-12-01T00:00:{i:02d}Z", "temperature_c": temp,
            "humidity_pct": 50.0 + i * 0.1, "pressure_hpa": 1013.0, "pm25_ugm3": 12.0}


def test_pic_detecte():
    d = Detector()
    for i in range(10):
        assert d.check(event(i)) == []
    assert d.check(event(10, temp=35.0))[0]["variable"] == "temperature_c"


def test_valeurs_figees():
    d = Detector()
    same = {**event(0)}
    alerts = [d.check(same) for _ in range(7)]
    assert alerts[-1][0]["alert_type"] == "fige"


def test_pm25_absent_accepte():
    d = Detector()
    for i in range(10):
        assert d.check({**event(i), "pm25_ugm3": None}) == []
