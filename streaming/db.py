import json
import os
from typing import Any

import psycopg2
from dotenv import load_dotenv

load_dotenv()


def get_pg_connection():
    return psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "localhost"),
        port=int(os.getenv("POSTGRES_PORT", "5432")),
        dbname=os.getenv("POSTGRES_DB", "ecostream_db"),
        user=os.getenv("POSTGRES_USER", "ecostream"),
        password=os.getenv("POSTGRES_PASSWORD", ""),
    )


def insert_measurement_idempotent(conn, payload: dict[str, Any]) -> None:
    row = {
        "event_id": payload.get("event_id"),
        "schema_version": payload.get("schema_version"),
        "station_id": payload.get("station_id"),
        "timestamp_utc": payload.get("timestamp_utc"),
        "temperature_c": payload.get("temperature_c"),
        "humidity_pct": payload.get("humidity_pct"),
        "pressure_hpa": payload.get("pressure_hpa"),
        "pm25_ugm3": payload.get("pm25_ugm3"),
        "source": payload.get("source"),
        "quality_flag": payload.get("quality_flag"),
    }
    sql = """
    INSERT INTO measurements (
        event_id, schema_version, station_id, timestamp_utc,
        temperature_c, humidity_pct, pressure_hpa, pm25_ugm3,
        source, quality_flag, ingest_time
    )
    VALUES (
        %(event_id)s, %(schema_version)s, %(station_id)s, %(timestamp_utc)s,
        %(temperature_c)s, %(humidity_pct)s, %(pressure_hpa)s, %(pm25_ugm3)s,
        %(source)s, %(quality_flag)s, NOW()
    )
    ON CONFLICT (event_id) DO NOTHING;
    """
    with conn.cursor() as cur:
        cur.execute(sql, row)
    conn.commit()


def insert_rolling_stat(
    conn,
    station_id: str,
    window_label: str,
    window_end_utc: str,
    stats: dict[str, Any],
) -> None:
    sql = """
    INSERT INTO rolling_stats (
        station_id, window_label, window_end_utc,
        sample_count, mean_temp_c, min_temp_c, max_temp_c, stddev_temp_c,
        ingest_time
    )
    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, NOW())
    ON CONFLICT (station_id, window_label, window_end_utc) DO NOTHING;
    """
    with conn.cursor() as cur:
        cur.execute(
            sql,
            (
                station_id,
                window_label,
                window_end_utc,
                stats["count"],
                stats["mean"],
                stats["min"],
                stats["max"],
                stats["stddev"],
            ),
        )
    conn.commit()


def insert_alert(
    conn,
    event_id: str | None,
    station_id: str | None,
    reason: str,
    detail: str,
) -> None:
    sql = """
    INSERT INTO alerts (event_id, station_id, reason, detail, created_at_utc, ingest_time)
    VALUES (%s, %s, %s, %s, NOW(), NOW());
    """
    with conn.cursor() as cur:
        cur.execute(sql, (event_id, station_id or "unknown", reason, detail))
    conn.commit()


def insert_rejected_event(
    conn,
    event_id: str | None,
    station_id: str | None,
    reject_reason: str,
    detail: str,
    raw_payload: Any,
) -> None:
    sql = """
    INSERT INTO rejected_events (
        event_id, station_id, reject_reason, detail, raw_json, ingest_time
    )
    VALUES (%s, %s, %s, %s, %s, NOW());
    """
    raw_str = (
        raw_payload
        if isinstance(raw_payload, str)
        else json.dumps(raw_payload, ensure_ascii=False)
    )
    with conn.cursor() as cur:
        cur.execute(sql, (event_id, station_id, reject_reason, detail, raw_str))
    conn.commit()
