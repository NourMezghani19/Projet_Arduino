"""Étape 1.4 : lit environment.raw, détecte, publie dans environment.alerts.

Méthode : z-score glissant + règle des valeurs figées. Le silence d'une station
se surveille avec le panneau « fraîcheur » de Grafana.
"""
import json
import os
import statistics
from collections import defaultdict, deque

SENSORS = {"temperature_c": 0.10, "humidity_pct": 0.40,
           "pressure_hpa": 0.10, "pm25_ugm3": 0.60}  # écart-type minimal
SEUIL = 3.0  # seuil z choisi sur le train à l'étape 1.2


class Detector:
    def __init__(self):
        self.history = defaultdict(lambda: deque(maxlen=12))

    def check(self, event):
        """Renvoie la liste des alertes d'un message (vide si tout va bien)."""
        past = self.history[event["station_id"]]
        alerts = []
        for sensor, floor in SENSORS.items():
            value = event.get(sensor)
            old = [e[sensor] for e in past if e.get(sensor) is not None]
            if value is None or len(old) < 3:
                continue
            z = abs(value - statistics.mean(old)) / max(statistics.stdev(old), floor)
            if z > SEUIL:
                alerts.append(self._alert(event, "pic", sensor, value, round(z, 2)))
        last = list(past)[-6:]
        if len(last) == 6 and all(e.get(s) == event.get(s)
                                  for e in last for s in SENSORS):
            alerts.append(self._alert(event, "fige", "all", None, None))
        past.append(event)
        return alerts

    @staticmethod
    def _alert(event, kind, variable, value, score):
        return {"event_id": event.get("event_id"), "station_id": event["station_id"],
                "timestamp_utc": event["timestamp_utc"], "alert_type": kind,
                "variable": variable, "value": value, "score": score,
                "method": "zscore+regles"}


def main():
    from kafka import KafkaConsumer, KafkaProducer

    server = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
    consumer = KafkaConsumer("environment.raw", bootstrap_servers=server,
                             group_id="anomaly-detector", auto_offset_reset="latest")
    producer = KafkaProducer(bootstrap_servers=server,
                             value_serializer=lambda v: json.dumps(v).encode())
    detector, seen = Detector(), deque(maxlen=5000)
    print(f"En écoute sur {server} (Ctrl+C pour arrêter)")
    for message in consumer:
        try:
            event = json.loads(message.value)
            if event["event_id"] in seen:  # doublon MQTT QoS 1
                continue
            seen.append(event["event_id"])
            for alert in detector.check(event):
                producer.send("environment.alerts", key=alert["station_id"].encode(),
                              value=alert)
                print("ALERTE", alert)
        except (ValueError, KeyError, TypeError) as error:
            print("message ignoré :", error)


if __name__ == "__main__":
    main()
