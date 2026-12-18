"""Envoie des messages de test sur MQTT pour démontrer le contrôle qualité (M4).

Aucun capteur n'est nécessaire : chaque scénario publie un message construit à
la main sur env/stations/station-test/measurements. Le consumer doit accepter
les messages valides et rejeter les autres avec le bon motif (table
rejected_events et compteurs affichés à l'arrêt du consumer).

Usage (pont + consumer en marche) :
    python tests/send_test_messages.py
"""
import json
import os
import time
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path

import paho.mqtt.client as mqtt
from dotenv import load_dotenv

load_dotenv(Path(__file__).resolve().parent.parent / ".env")

BROKER = os.getenv("MQTT_BROKER_HOST", "localhost")
PORT = int(os.getenv("MQTT_BROKER_PORT", "1883"))
USER = os.getenv("MQTT_USERNAME", "ecostream_user")
PASS = os.getenv("MQTT_PASSWORD", "")
STATION = "station-test"
TOPIC = f"env/stations/{STATION}/measurements"


def iso(dt):
    return dt.strftime("%Y-%m-%dT%H:%M:%SZ")


def base(dt, seq):
    return {
        "event_id": str(uuid.uuid4()), "schema_version": "1.0", "station_id": STATION,
        "timestamp_utc": iso(dt), "temperature_c": 21.0, "humidity_pct": 48.0,
        "pressure_hpa": 1013.0, "pm25_ugm3": None, "source": "synthetic",
        "quality_flag": "ok", "seq": seq,
    }


def scenarios():
    now = datetime.now(timezone.utc) - timedelta(seconds=60)  # pas de date future
    ok = base(now, 0)
    yield "1. message valide", "ACCEPTÉ", json.dumps(ok)
    yield "2. doublon exact (même event_id, effet QoS 1)", "doublon", json.dumps(ok)
    m = base(now + timedelta(seconds=3), 1)
    m["temperature_c"] = None
    m["quality_flag"] = "missing"
    yield "3. valeur manquante bien signalée (null + missing)", "ACCEPTÉ", json.dumps(m)
    m = base(now + timedelta(seconds=6), 2)
    m["temperature_c"] = 150.0
    yield "4. température impossible (150 °C)", "plage", json.dumps(m)
    m = base(now + timedelta(seconds=9), 3)
    del m["humidity_pct"]
    yield "5. champ obligatoire absent", "schema", json.dumps(m)
    m = base(now + timedelta(seconds=12), 4)
    m["source"] = "esp32-sim"
    yield "6. source hors contrat", "schema", json.dumps(m)
    m = base(now + timedelta(seconds=15), 5)
    m["temperature_c"] = None
    yield "7. null sans quality_flag missing", "schema", json.dumps(m)
    m = base(now - timedelta(minutes=10), 6)
    yield "8. message en retard de 10 min", "retard", json.dumps(m)
    m = base(now - timedelta(seconds=20), 7)
    yield "9. message plus ancien que le dernier accepté", "ordre", json.dumps(m)
    yield "10. JSON illisible", "schema", '{"event_id": "abc", "temperature_c": '


def main():
    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id="ecostream-tests")
    client.username_pw_set(USER, PASS)
    client.connect(BROKER, PORT, keepalive=30)
    client.loop_start()
    print(f"Envoi des scénarios sur {BROKER}:{PORT} / {TOPIC}\n")
    print(f"{'Scénario':52s} Résultat attendu")
    for name, expected, payload in scenarios():
        client.publish(TOPIC, payload, qos=1).wait_for_publish(timeout=5)
        print(f"{name:52s} {expected}")
        time.sleep(0.5)
    client.loop_stop()
    client.disconnect()
    print("\nVérifie dans PostgreSQL :")
    print("  SELECT reject_reason, count(*) FROM rejected_events "
          "WHERE station_id = 'station-test' GROUP BY 1;")


if __name__ == "__main__":
    main()
