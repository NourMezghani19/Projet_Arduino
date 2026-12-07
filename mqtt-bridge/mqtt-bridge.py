import json
import os
import signal
import sys
from pathlib import Path
from confluent_kafka import Producer
from dotenv import load_dotenv
import paho.mqtt.client as mqtt

BASE_DIR = Path(__file__).resolve().parent.parent
load_dotenv(BASE_DIR / ".env")

MQTT_HOST = os.getenv("MQTT_BROKER_HOST", "localhost")
MQTT_PORT = int(os.getenv("MQTT_BROKER_PORT", "1883"))
MQTT_USER = os.getenv("MQTT_USERNAME", "ecostream_user")
MQTT_PASS = os.getenv("MQTT_PASSWORD", "mot_de_passe_mqtt_a_changer")
MQTT_TOPIC = "env/stations/+/measurements"

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_RAW_TOPIC = os.getenv("KAFKA_RAW_TOPIC", "environment.raw")

running = True


def handle_stop(signum, frame):
    global running
    running = False


signal.signal(signal.SIGINT, handle_stop)
signal.signal(signal.SIGTERM, handle_stop)


def create_kafka_producer() -> Producer:
    return Producer({
        "bootstrap.servers": KAFKA_BOOTSTRAP,
        "client.id": "ecostream-mqtt-bridge",
        "acks": "all",
    })


def delivery_report(err, msg):
    if err is not None:
        print(f"[ERREUR KAFKA] Échec de livraison : {err}", file=sys.stderr)


def main():
    producer = create_kafka_producer()

    def on_connect(client, userdata, flags, reason_code, properties):
        if reason_code == 0:
            print(f"[MQTT] Connecté à {MQTT_HOST}:{MQTT_PORT}, abonnement à '{MQTT_TOPIC}'")
            client.subscribe(MQTT_TOPIC, qos=1)
        else:
            print(f"[MQTT] Échec de connexion : code {reason_code}", file=sys.stderr)

    def on_message(client, userdata, msg):
        raw_bytes = msg.payload
        key_str = msg.topic.split("/")[2] if len(msg.topic.split("/")) >= 3 else "unknown"
        try:
            data = json.loads(raw_bytes.decode("utf-8"))
            if isinstance(data, dict) and data.get("station_id"):
                key_str = str(data["station_id"])
        except Exception:
            pass

        producer.produce(
            topic=KAFKA_RAW_TOPIC,
            key=key_str.encode("utf-8"),
            value=raw_bytes,
            callback=delivery_report,
        )
        producer.poll(0)
        print(f"[PONT] {msg.topic} -> {KAFKA_RAW_TOPIC} (clé={key_str})")

    mqtt_client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id="ecostream-mqtt-bridge")
    mqtt_client.username_pw_set(MQTT_USER, MQTT_PASS)
    mqtt_client.reconnect_delay_set(min_delay=1, max_delay=15)
    mqtt_client.on_connect = on_connect
    mqtt_client.on_message = on_message

    mqtt_client.connect(MQTT_HOST, MQTT_PORT, keepalive=60)
    mqtt_client.loop_start()

    try:
        while running:
            producer.poll(0.2)
    finally:
        print("\n[PONT] Arrêt en cours, vidage des buffers...")
        mqtt_client.loop_stop()
        mqtt_client.disconnect()
        producer.flush(timeout=10)
        print("[PONT] Arrêté proprement.")


if __name__ == "__main__":
    main()