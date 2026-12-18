"""Campagne de mesure : écoute environment.raw puis affiche débit/latence/pertes.

Usage : python tests/campagne.py 25      (durée en minutes)
Latence mesurée : acquisition (timestamp_utc) -> arrivée dans Kafka.
"""
import json
import os
import statistics
import sys
import time
from datetime import datetime

from kafka import KafkaConsumer

minutes = float(sys.argv[1]) if len(sys.argv) > 1 else 25
consumer = KafkaConsumer("environment.raw", auto_offset_reset="latest",
                         bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP", "localhost:9092"))
ids, latencies, seqs, duplicates = set(), [], {}, 0
start = time.time()
while time.time() - start < minutes * 60:
    for records in consumer.poll(timeout_ms=1000).values():
        for r in records:
            try:
                e = json.loads(r.value)
                e["event_id"], e["timestamp_utc"]
            except (ValueError, TypeError, KeyError):
                continue  # message illisible : ignoré (compté par le consumer)
            if e["event_id"] in ids:
                duplicates += 1
                continue
            ids.add(e["event_id"])
            sent = datetime.fromisoformat(e["timestamp_utc"].replace("Z", "+00:00"))
            latencies.append(r.timestamp / 1000 - sent.timestamp())
            if "seq" in e:
                seqs.setdefault(e.get("station_id", "?"), []).append(e["seq"])

print(f"Durée : {minutes} min | messages uniques : {len(ids)} | doublons : {duplicates}")
print(f"Débit : {len(ids) / (minutes * 60):.2f} msg/s")
if len(latencies) > 1:
    p95 = statistics.quantiles(latencies, n=20, method="inclusive")[-1]
    print(f"Latence p50 : {statistics.median(latencies):.2f} s | p95 : {p95:.2f} s")
for station, values in seqs.items():
    lost = max(values) - min(values) + 1 - len(set(values))
    attendu = max(values) - min(values) + 1
    print(f"{station} : {len(set(values))}/{attendu} reçus, {lost} message(s) perdu(s) "
          f"d'après seq ({100 * lost / attendu:.1f} %)")
if not seqs:
    print("Pas de champ seq : pertes non mesurables (ajoutez-le dans l'ESP32)")
