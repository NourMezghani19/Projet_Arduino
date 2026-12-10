"""EcoStream - génère des mesures synthétiques, injecte des anomalies étiquetées.

Sorties (dossier datasets/) :
  - measurements_injected.csv : les mesures, SANS étiquette (entrée des modèles)
  - ground_truth.csv          : la vérité terrain (sert uniquement à évaluer)

Aucune bibliothèque à installer. Même graine => mêmes fichiers.
"""

import csv
import math
import random
import uuid
from collections import Counter
from datetime import datetime, timedelta, timezone
from pathlib import Path

SEED = 42
STATIONS = ["station_01", "station_02"]  # à adapter à vos station_id
START = datetime(2026, 12, 1, tzinfo=timezone.utc)
STEP_S = 5                               # une mesure toutes les 5 s
N = 24 * 3600 // STEP_S                  # 24 h par station
TRAIN_END = int(N * 0.7)                 # 70 % train, 30 % test, chronologique

# Durée de chaque épisode, en nombre de mesures
LENGTHS = {"pic": (1, 3), "derive": (240, 240), "fige": (60, 60), "absence": (24, 24)}
# Nombre d'épisodes par station et par période
EPISODES = {
    "train": {"pic": 8, "derive": 1, "fige": 2, "absence": 2},
    "test": {"pic": 6, "derive": 1, "fige": 2, "absence": 2},
}
SENSORS = ["temperature_c", "humidity_pct", "pressure_hpa", "pm25_ugm3"]

OUT_DIR = Path(__file__).resolve().parent.parent / "datasets"


def normal_signal(rng, station_index):
    """Signal normal : cycle journalier + bruit qui évolue doucement."""
    rows = []
    drift_t = drift_h = drift_p = drift_pm = 0.0
    for i in range(N):
        day = math.sin(2 * math.pi * (i / N - 0.25))  # froid la nuit, chaud le jour
        drift_t = 0.99 * drift_t + rng.gauss(0, 0.02)
        drift_h = 0.99 * drift_h + rng.gauss(0, 0.10)
        drift_p = 0.999 * drift_p + rng.gauss(0, 0.02)
        drift_pm = 0.98 * drift_pm + rng.gauss(0, 0.20)
        rows.append({
            "temperature_c": 20 + station_index + 3 * day + drift_t + rng.gauss(0, 0.05),
            "humidity_pct": 50 - 8 * day + drift_h + rng.gauss(0, 0.20),
            "pressure_hpa": 1013 + drift_p + rng.gauss(0, 0.05),
            "pm25_ugm3": max(0.0, 12 + 2 * station_index + drift_pm + rng.gauss(0, 0.30)),
        })
    return rows


def plan_episodes(rng, split):
    """Place les épisodes dans des créneaux séparés, donc sans chevauchement."""
    first, last = (0, TRAIN_END) if split == "train" else (TRAIN_END, N)
    kinds = [kind for kind, count in EPISODES[split].items() for _ in range(count)]
    rng.shuffle(kinds)
    slot = (last - first) // len(kinds)
    margin = 70  # mesures normales avant chaque épisode
    for n, kind in enumerate(kinds):
        length = rng.randint(*LENGTHS[kind])
        start = first + n * slot + rng.randint(margin, slot - length - 1)
        yield kind, start, length


def inject(rng, rows, kind, start, length):
    """Modifie les mesures et renvoie le nom de la variable touchée."""
    if kind == "pic":
        variable, low, high = rng.choice(
            [("temperature_c", 6, 12), ("pm25_ugm3", 30, 80)]
        )
        height = rng.uniform(low, high)
        for i in range(start, start + length):
            rows[i][variable] += height
        return variable
    if kind == "derive":
        for k in range(length):
            rows[start + k]["temperature_c"] += 5.0 * (k + 1) / length
        return "temperature_c"
    if kind == "fige":
        frozen = dict(rows[start - 1])
        for i in range(start, start + length):
            rows[i] = dict(frozen)
        return "all"
    return "all"  # absence : les lignes seront retirées à l'écriture


def main():
    rng = random.Random(SEED)
    measurements, truth = [], []

    for s, station in enumerate(STATIONS):
        rows = normal_signal(rng, s)
        labels = {}  # position -> (type, identifiant d'épisode, variable)
        for split in ("train", "test"):
            for n, (kind, start, length) in enumerate(plan_episodes(rng, split)):
                variable = inject(rng, rows, kind, start, length)
                episode = f"{station}-{split}-{n:02d}"
                for i in range(start, start + length):
                    labels[i] = (kind, episode, variable)

        for i, values in enumerate(rows):
            ts = (START + timedelta(seconds=i * STEP_S)).strftime("%Y-%m-%dT%H:%M:%SZ")
            event_id = str(uuid.uuid5(uuid.NAMESPACE_URL, f"ecostream/{station}/{ts}"))
            kind, episode, variable = labels.get(i, ("normal", "", ""))
            truth.append({
                "event_id": event_id, "station_id": station, "timestamp_utc": ts,
                "split": "train" if i < TRAIN_END else "test",
                "is_anomaly": int(kind != "normal"), "anomaly_type": kind,
                "anomaly_id": episode, "variable": variable,
            })
            if kind == "absence":
                continue  # la mesure n'arrive jamais
            measurements.append({
                "event_id": event_id, "schema_version": "1.0", "station_id": station,
                "timestamp_utc": ts,
                **{name: round(values[name], 2) for name in SENSORS},
                "source": "synthetic", "quality_flag": "ok",
            })

    OUT_DIR.mkdir(exist_ok=True)
    for name, data in (("measurements_injected.csv", measurements),
                       ("ground_truth.csv", truth)):
        data.sort(key=lambda r: (r["timestamp_utc"], r["station_id"]))
        with open(OUT_DIR / name, "w", newline="", encoding="utf-8") as f:
            writer = csv.DictWriter(f, fieldnames=list(data[0]))
            writer.writeheader()
            writer.writerows(data)
        print(f"{name} : {len(data)} lignes")

    print("\nMesures par période et par type :")
    counts = Counter((r["split"], r["anomaly_type"]) for r in truth)
    for (split, kind), count in sorted(counts.items(), key=lambda x: (x[0][0] != "train", x[0][1])):
        print(f"  {split:5} {kind:8} {count:6}")

    missing = sum(r["anomaly_type"] == "absence" for r in truth)
    assert len(truth) - len(measurements) == missing
    assert len({r["event_id"] for r in truth}) == len(truth)
    print("\nVérifications OK")


if __name__ == "__main__":
    main()
