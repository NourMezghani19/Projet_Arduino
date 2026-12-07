import json
import os
import signal
import sys
from datetime import datetime, timezone
from pathlib import Path

from confluent_kafka import Consumer, KafkaError, Producer
from dotenv import load_dotenv

from streaming.Validation import build_validator, validate_measurement

BASE_DIR = Path(__file__).resolve().parent.parent
load_dotenv(BASE_DIR / ".env")

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
RAW_TOPIC = os.getenv("KAFKA_RAW_TOPIC", "environment.raw")
CLEAN_TOPIC = os.getenv("KAFKA_CLEAN_TOPIC", "environment.clean")
ALERTS_TOPIC = os.getenv("KAFKA_ALERTS_TOPIC", "environment.alerts")
GROUP_ID = os.getenv("KAFKA_PROCESSOR_GROUP_ID", "ecostream-validator-group")

running = True


def handle_stop(signum, frame):
    global running
    running = False


signal.signal(signal.SIGINT, handle_stop)
signal.signal(signal.SIGTERM, handle_stop)


def create_consumer() -> Consumer:
    return Consumer({
        "bootstrap.servers": KAFKA_BOOTSTRAP,
        "group.id": GROUP_ID,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": True,
    })


def create_producer() -> Producer:
    return Producer({
        "bootstrap.servers": KAFKA_BOOTSTRAP,
        "client.id": "ecostream-stream-processor",
        "acks": "all",
    })


def delivery_report(err, msg):
    if err is not None:
        print(f"[ERREUR KAFKA] Échec de publication : {err}", file=sys.stderr)


def main():
    validator = build_validator()
    consumer = create_consumer()
    producer = create_producer()

    consumer.subscribe([RAW_TOPIC])
    print(f"[PROCESSOR] Écoute sur '{RAW_TOPIC}' -> clean='{CLEAN_TOPIC}', alerts='{ALERTS_TOPIC}'")

    try:
        while running:
            msg = consumer.poll(timeout=0.5)
            if msg is None:
                producer.poll(0)
                continue

            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    continue
                print(f"[ERREUR CONSUMER] {msg.error()}", file=sys.stderr)
                continue

            raw_bytes = msg.value() or b""
            key_bytes = msg.key()
            key_str = key_bytes.decode("utf-8", errors="replace") if key_bytes else "unknown"

            try:
                payload = json.loads(raw_bytes.decode("utf-8"))
            except Exception as exc:
                alert_event = {
                    "detected_at_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
                    "station_id": key_str,
                    "reason": "invalid_json",
                    "errors": [str(exc)],
                    "raw_payload": raw_bytes.decode("utf-8", errors="replace"),
                }
                producer.produce(
                    topic=ALERTS_TOPIC,
                    key=key_str.encode("utf-8"),
                    value=json.dumps(alert_event).encode("utf-8"),
                    callback=delivery_report,
                )
                producer.poll(0)
                print(f"[ALERT] JSON invalide (clé={key_str}) -> {ALERTS_TOPIC}")
                continue

            if isinstance(payload, dict) and payload.get("station_id"):
                key_str = str(payload["station_id"])
                key_bytes = key_str.encode("utf-8")

            is_valid, errors = validate_measurement(payload, validator)
            if is_valid:
                producer.produce(
                    topic=CLEAN_TOPIC,
                    key=key_bytes,
                    value=json.dumps(payload).encode("utf-8"),
                    callback=delivery_report,
                )
                producer.poll(0)
                print(f"[CLEAN] station={key_str} event_id={payload.get('event_id')} -> {CLEAN_TOPIC}")
            else:
                alert_event = {
                    "detected_at_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
                    "station_id": key_str,
                    "event_id": payload.get("event_id") if isinstance(payload, dict) else None,
                    "reason": "validation_failed",
                    "errors": errors,
                    "payload": payload,
                }
                producer.produce(
                    topic=ALERTS_TOPIC,
                    key=key_bytes,
                    value=json.dumps(alert_event).encode("utf-8"),
                    callback=delivery_report,
                )
                producer.poll(0)
                print(f"[ALERT] station={key_str} motifs={errors} -> {ALERTS_TOPIC}")
    finally:
        print("\n[PROCESSOR] Arrêt en cours...")
        consumer.close()
        producer.flush(timeout=10)
        print("[PROCESSOR] Arrêté proprement.")


if __name__ == "__main__":
    main()