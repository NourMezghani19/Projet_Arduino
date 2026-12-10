"""Chargement, features et métriques partagés par les détecteurs."""
from pathlib import Path

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parent.parent
SENSORS = ["temperature_c", "humidity_pct", "pressure_hpa", "pm25_ugm3"]
WINDOW = 12  # 12 mesures = 1 minute
# écart-type minimal par capteur (évite de diviser par presque zéro)
FLOOR = {"temperature_c": 0.10, "humidity_pct": 0.40,
         "pressure_hpa": 0.10, "pm25_ugm3": 0.60}
FEATURES = [f"{s}_{k}" for s in SENSORS for k in ("val", "ecart", "diff", "std")]


def load():
    m = pd.read_csv(ROOT / "datasets/measurements_injected.csv",
                    parse_dates=["timestamp_utc"])
    t = pd.read_csv(ROOT / "datasets/ground_truth.csv",
                    parse_dates=["timestamp_utc"])
    return m, t


def build_features(m):
    """4 features par capteur, calculées avec le PASSÉ uniquement."""
    parts = []
    for _, g in m.groupby("station_id"):
        g = g.sort_values("timestamp_utc").copy()
        for s in SENSORS:
            past = g[s].shift(1).rolling(WINDOW, min_periods=3)
            g[f"{s}_val"] = g[s]
            g[f"{s}_ecart"] = g[s] - past.mean()
            g[f"{s}_diff"] = g[s].diff()
            g[f"{s}_std"] = g[s].rolling(WINDOW, min_periods=3).std()
        parts.append(g)
    out = pd.concat(parts)
    out[FEATURES] = out[FEATURES].fillna(0.0)
    return out


def zscore(f):
    """Plus grand |écart / écart-type récent| parmi les capteurs."""
    scores = []
    for s in SENSORS:
        std = f.groupby("station_id")[s].transform(
            lambda x: x.shift(1).rolling(WINDOW, min_periods=3).std())
        scores.append(f[f"{s}_ecart"].abs() / std.fillna(0).clip(lower=FLOOR[s]))
    return pd.concat(scores, axis=1).max(axis=1)


def join_truth(f, truth, flags):
    """Associe les alertes (True/False) à la vérité terrain."""
    d = truth.merge(f[["event_id"]].assign(alert=np.asarray(flags)),
                    on="event_id", how="left")
    d["alert"] = d["alert"].fillna(False).astype(bool)
    return d


def add_rules(d, f):
    """Règles simples : silence > 15 s (absence) et valeurs figées."""
    frozen = pd.Series(True, index=f.index)
    for s in SENSORS:
        same = f.groupby("station_id")[s].diff().eq(0)
        run = same.groupby(f["station_id"]).transform(
            lambda x: x.astype(int).rolling(6).sum())
        frozen &= run.eq(6)
    d = d.merge(f[["event_id"]].assign(frozen=frozen.to_numpy()),
                on="event_id", how="left")
    d = d.sort_values(["station_id", "timestamp_utc"])
    received = d["timestamp_utc"].where(d["frozen"].notna())
    silence = d["timestamp_utc"] - received.groupby(d["station_id"]).ffill()
    d["alert"] = (d["alert"] | d["frozen"].eq(True)
                  | (silence >= pd.Timedelta(seconds=15)))
    return d


def f1_score(d):
    tp = (d.alert & (d.is_anomaly == 1)).sum()
    fp = (d.alert & (d.is_anomaly == 0)).sum()
    fn = (~d.alert & (d.is_anomaly == 1)).sum()
    return 2 * tp / max(2 * tp + fp + fn, 1)


def metrics(d, method, split="test"):
    """Précision, rappel, F1 par type + fausses alertes par heure-station."""
    d = d[d.split == split]
    hours = len(d) * 5 / 3600
    fp = int((d.alert & (d.is_anomaly == 0)).sum())
    rows = []
    for kind in ["pic", "derive", "fige", "absence", "TOTAL"]:
        a = d[d.is_anomaly == 1] if kind == "TOTAL" else d[d.anomaly_type == kind]
        tp = int(a.alert.sum())
        precision = tp / (tp + fp) if tp + fp else 0.0
        recall = tp / len(a) if len(a) else 0.0
        f1 = 2 * precision * recall / (precision + recall) if tp else 0.0
        rows.append({"methode": method, "type": kind,
                     "precision": round(precision, 3), "rappel": round(recall, 3),
                     "f1": round(f1, 3),
                     "episodes": f"{a[a.alert].anomaly_id.nunique()}/{a.anomaly_id.nunique()}",
                     "fausses_alertes_h": round(fp / hours, 2)})
    return pd.DataFrame(rows)
