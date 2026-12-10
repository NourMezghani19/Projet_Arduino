from collections import deque
import json
import math
import os
from typing import Any

from confluent_kafka import Consumer, KafkaError, Producer
from dotenv import load_dotenv

from streaming.Validation import StreamValidator, parse_utc_timestamp
from streaming.db import (
    get_pg_connection,
    insert_alert,
    insert_measurement_idempotent,
    insert_rejected_event,
    insert_rolling_stat,
)

load_dotenv()

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
RAW_TOPIC = os.getenv("KAFKA_RAW_TOPIC", "environment.raw")
CLEAN_TOPIC = os.getenv("KAFKA_CLEAN_TOPIC", "environment.clean")
ALERTS_TOPIC = os.getenv("KAFKA_ALERTS_TOPIC", "environment.alerts")
GROUP_ID = os.getenv("KAFKA_CONSUMER_GROUP", "ecostream-bloc2-consumer")


def _parse_ts_epoch(ts_str: str) -> float:
    return parse_utc_timestamp(ts_str).timestamp()


def _stats(values: list[float]) -> dict[str, float | int | None]:
    n = len(values)
    if n == 0:
        return {"count": 0, "mean": None, "min": None, "max": None, "stddev": None}
    mean_val = sum(values) / n
    min_val = min(values)
    max_val = max(values)
    variance = sum((x - mean_val) ** 2 for x in values) / n
    return {
        "count": n,
        "mean": round(mean_val, 3),
        "min": round(min_val, 3),
        "max": round(max_val, 3),
        "stddev": round(math.sqrt(variance), 3),
    }


class RollingWindowTracker:
    """Maintient par station une file glissante (deque) sur 300s et calcule 1m (60s) et 5m (300s)."""

    def __init__(self, max_window_seconds: int = 300):
        self.max_window_seconds = max_window_seconds
        self.windows: dict[str, deque[tuple[float, float]]] = {}

    def add_and_compute(
        self, station_id: str, ts_epoch: float, temp_c: float | None
    ) -> dict[str, dict[str, float | int | None]]:
        if station_id not in self.windows:
            self.windows[station_id] = deque()

        dq = self.windows[station_id]
        cutoff_5m = ts_epoch - self.max_window_seconds
        cutoff_1m = ts_epoch - 60.0

        while dq and dq[0][0] < cutoff_5m:
            dq.popleft()

        if temp_c is not None:
            dq.append((ts_epoch, float(temp_c)))

        vals_5m = [v for _, v in dq]
        vals_1m = [v for t, v in dq if t >= cutoff_1m]

        return {
            "1m": _stats(vals_1m),
            "5m": _stats(vals_5m),
        }


def build_consumer() -> Consumer:
    return Consumer(
        {
            "bootstrap.servers": BOOTSTRAP,
            "group.id": GROUP_ID,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }
    )


def build_producer() -> Producer:
    return Producer(
        {
            "bootstrap.servers": BOOTSTRAP,
            "acks": "all",
            "enable.idempotence": True,
        }
    )


def delivery_callback(err: Any, msg: Any) -> None:
    if err is not None:
        print(f"[Erreur livraison Kafka] {err}")


def main() -> None:
    validator = StreamValidator()
    tracker = RollingWindowTracker(max_window_seconds=300)
    consumer = build_consumer()
    producer = build_producer()
    pg_conn = get_pg_connection()

    consumer.subscribe([RAW_TOPIC])
    print(f"[Consumer] En écoute sur '{RAW_TOPIC}' -> '{CLEAN_TOPIC}' / '{ALERTS_TOPIC}' + PostgreSQL")

    try:
        while True:
            msg = consumer.poll(timeout=1.0)
            if msg is None:
                continue

            if msg.error():
                if msg.error().code() != KafkaError._PARTITION_EOF:
                    print(f"[Erreur consommateur Kafka] {msg.error()}")
                continue

            raw_text = msg.value().decode("utf-8", errors="replace") if msg.value() else ""

            try:
                payload = json.loads(raw_text)
            except json.JSONDecodeError as exc:
                detail_str = f"JSON invalide: {exc}"
                validator.rejection_counts["schema"] = validator.rejection_counts.get("schema", 0) + 1
                alert_payload = {
                    "reason": "schema",
                    "errors": [detail_str],
                    "raw_payload": raw_text,
                    "rejection_counts": validator.rejection_counts,
                }
                producer.produce(
                    topic=ALERTS_TOPIC,
                    key=msg.key() or b"unknown",
                    value=json.dumps(alert_payload).encode("utf-8"),
                    callback=delivery_callback,
                )
                insert_rejected_event(pg_conn, None, None, "schema", detail_str, raw_text)
                insert_alert(pg_conn, None, "unknown", "schema", detail_str)
                producer.poll(0)
                consumer.commit(asynchronous=False)
                continue

            is_valid, reason, errors = validator.validate_event(payload)
            station_id = str(payload.get("station_id", "unknown"))
            key_bytes = station_id.encode("utf-8")

            if is_valid:
                ts_epoch = _parse_ts_epoch(payload["timestamp_utc"])
                temp_val = payload.get("temperature_c")
                windows = tracker.add_and_compute(station_id, ts_epoch, temp_val)

                clean_payload = {
                    **payload,
                    "quality_flag": "clean" if payload.get("quality_flag") == "ok" else payload.get("quality_flag"),
                    "windows_temperature_c": windows,
                }

                producer.produce(
                    topic=CLEAN_TOPIC,
                    key=key_bytes,
                    value=json.dumps(clean_payload).encode("utf-8"),
                    callback=delivery_callback,
                )

                insert_measurement_idempotent(pg_conn, clean_payload)
                for win_label, win_stats in windows.items():
                    insert_rolling_stat(pg_conn, station_id, win_label, payload["timestamp_utc"], win_stats)

                print(f"[CLEAN+PG] {station_id} | 1m={windows['1m']} | 5m={windows['5m']}")
            else:
                detail_str = " ; ".join(errors) if errors else "Événement rejeté"
                alert_payload = {
                    "reason": reason,
                    "errors": errors,
                    "event_id": payload.get("event_id"),
                    "station_id": payload.get("station_id"),
                    "timestamp_utc": payload.get("timestamp_utc"),
                    "payload": payload,
                    "rejection_counts": validator.rejection_counts,
                }
                producer.produce(
                    topic=ALERTS_TOPIC,
                    key=key_bytes,
                    value=json.dumps(alert_payload).encode("utf-8"),
                    callback=delivery_callback,
                )

                insert_rejected_event(
                    pg_conn,
                    payload.get("event_id"),
                    payload.get("station_id"),
                    reason or "schema",
                    detail_str,
                    payload,
                )
                insert_alert(
                    pg_conn,
                    payload.get("event_id"),
                    payload.get("station_id"),
                    reason or "schema",
                    detail_str,
                )
                print(f"[ALERT/{reason}+PG] {station_id} | {detail_str}")

            producer.poll(0)
            consumer.commit(asynchronous=False)

    except KeyboardInterrupt:
        print("\n[Consumer] Arrêt propre en cours...")
    finally:
        producer.flush()
        consumer.close()
        pg_conn.close()
        print("[Consumer] Arrêté. Compteurs de rejet :", validator.rejection_counts)


if __name__ == "__main__":
    main()
