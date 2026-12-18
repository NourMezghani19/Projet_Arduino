"""Démonstration du rejeu Kafka (tâche M3) et de l'idempotence du stockage.

Relit TOUT le topic environment.raw depuis le début avec un nouveau groupe de
consommateurs, puis (option --reinsert) réinsère les mesures valides dans
PostgreSQL. Grâce à ON CONFLICT (event_id) DO NOTHING, aucune ligne n'est créée
en double : c'est la preuve que le rejeu est sans danger.

Usage (à la racine du projet) :
    python -m streaming.replay                 # relecture + comptage
    python -m streaming.replay --reinsert      # relecture + réinsertion idempotente
"""
import argparse
import json
import os
import time
import uuid
from collections import Counter

from confluent_kafka import Consumer, KafkaError
from dotenv import load_dotenv

load_dotenv()

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
RAW_TOPIC = os.getenv("KAFKA_RAW_TOPIC", "environment.raw")


def count_measurements(conn) -> int:
    with conn.cursor() as cur:
        cur.execute("SELECT count(*) FROM measurements")
        return cur.fetchone()[0]


def main() -> None:
    parser = argparse.ArgumentParser(description="Rejeu du topic environment.raw")
    parser.add_argument("--reinsert", action="store_true",
                        help="réinsérer les mesures valides dans PostgreSQL")
    parser.add_argument("--idle", type=float, default=5.0,
                        help="arrêt après N secondes sans nouveau message")
    args = parser.parse_args()

    group = f"ecostream-replay-{uuid.uuid4().hex[:8]}"  # nouveau groupe = relecture complète
    consumer = Consumer({
        "bootstrap.servers": BOOTSTRAP,
        "group.id": group,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    })
    consumer.subscribe([RAW_TOPIC])

    pg = validator = None
    before = 0
    if args.reinsert:
        from streaming.Validation import StreamValidator
        from streaming.db import get_pg_connection, insert_measurement_idempotent
        pg = get_pg_connection()
        before = count_measurements(pg)
        # retard ignoré : on relit volontairement des messages anciens
        validator = StreamValidator(max_delay_seconds=10 ** 9)

    print(f"Rejeu de '{RAW_TOPIC}' depuis le début (groupe {group})...")
    per_station, invalid, reinserted = Counter(), 0, 0
    first_ts = last_ts = None
    last_message = time.time()
    while time.time() - last_message < args.idle:
        msg = consumer.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            if msg.error().code() != KafkaError._PARTITION_EOF:
                print("Erreur Kafka :", msg.error())
            continue
        last_message = time.time()
        try:
            event = json.loads(msg.value())
            station = str(event.get("station_id", "inconnue"))
        except (ValueError, TypeError):
            invalid += 1
            continue
        per_station[station] += 1
        ts = event.get("timestamp_utc")
        if ts:
            first_ts = min(first_ts, ts) if first_ts else ts
            last_ts = max(last_ts, ts) if last_ts else ts
        if validator is not None:
            ok, _, _ = validator.validate_event(event)
            if ok:
                insert_measurement_idempotent(pg, event)
                reinserted += 1
    consumer.close()

    total = sum(per_station.values())
    print(f"\nMessages relus : {total} (+ {invalid} JSON invalides)")
    print(f"Période couverte : {first_ts} -> {last_ts}")
    for station, n in sorted(per_station.items()):
        print(f"  {station:15s} {n:7d} messages")
    if pg is not None:
        after = count_measurements(pg)
        print(f"\nMesures valides réinsérées : {reinserted}")
        print(f"Lignes dans measurements : avant = {before}, après = {after}, "
              f"nouvelles = {after - before}")
        print("=> Rejeu idempotent : aucune mesure en double." if after - before == 0
              else "=> Des mesures absentes de la base ont été récupérées par le rejeu.")
        pg.close()


if __name__ == "__main__":
    main()
