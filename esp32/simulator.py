import json
import math
import os
import random
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path

from dotenv import load_dotenv
import paho.mqtt.client as mqtt

BASE_DIR = Path(__file__).resolve().parent.parent
load_dotenv(BASE_DIR / ".env")

BROKER = os.getenv("MQTT_BROKER_HOST", "localhost")
PORT = int(os.getenv("MQTT_BROKER_PORT", "1883"))
USER = os.getenv("MQTT_USERNAME", "ecostream_user")
PASS = os.getenv("MQTT_PASSWORD", "mot_de_passe_mqtt_a_changer")
STATION_ID = os.getenv("SIM_STATION_ID", "station-02")
TOPIC = f"env/stations/{STATION_ID}/measurements"


def on_connect(client, userdata, flags, reason_code, properties):
    if reason_code == 0:
        print(f"[MQTT] Connecté à {BROKER}:{PORT}")
    else:
        print(f"[MQTT] Échec de connexion (code {reason_code})")


def on_disconnect(client, userdata, disconnect_flags, reason_code, properties):
    if reason_code != 0:
        print(f"[MQTT] Déconnexion inattendue (code {reason_code}), reconnexion auto...")


def main():
    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=f"sim-{STATION_ID}")
    client.username_pw_set(USER, PASS)
    client.on_connect = on_connect
    client.on_disconnect = on_disconnect
    client.reconnect_delay_set(min_delay=1, max_delay=30)

    client.connect(BROKER, PORT, keepalive=60)
    client.loop_start()

    print(f"Simulateur {STATION_ID} démarré -> publication sur {TOPIC}")
    step = 0

    try:
        while True:
            # Cycle jour/nuit simulé + léger bruit aléatoire
            cycle = math.sin(step / 20.0) * 3.0
            is_missing = random.random() < 0.05  # 5 % de valeurs manquantes simulées

            payload = {
                "event_id": str(uuid.uuid4()),
                "schema_version": "1.0",
                "station_id": STATION_ID,
                "timestamp_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
                "temperature_c": None if is_missing else round(21.5 + cycle + random.uniform(-0.4, 0.4), 2),
                "humidity_pct": round(max(0.0, min(100.0, 52.0 - cycle + random.uniform(-1.0, 1.0))), 2),
                "pressure_hpa": round(1013.2 + random.uniform(-0.8, 0.8), 2),
                "pm25_ugm3": round(12.0 + random.uniform(0.0, 5.0), 2),
                "source": "synthetic",
                "quality_flag": "missing" if is_missing else "ok",
                "seq": step,  # compteur pour mesurer les pertes (tests/campagne.py)
            }

            info = client.publish(TOPIC, json.dumps(payload), qos=1)
            info.wait_for_publish(timeout=5)
            print(
                f"[Envoyé QoS 1] {payload['timestamp_utc']} | "
                f"T={payload['temperature_c']}°C | flag={payload['quality_flag']}"
            )
            step += 1
            time.sleep(3)
    except KeyboardInterrupt:
        print("\nArrêt du simulateur.")
    finally:
        client.loop_stop()
        client.disconnect()


if __name__ == "__main__":
    main()