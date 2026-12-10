"""Étape 1.3 : Isolation Forest (appris sur le train, évalué sur le test)."""
import pandas as pd
from sklearn.ensemble import IsolationForest

from common import (FEATURES, ROOT, add_rules, build_features, f1_score,
                    join_truth, load, metrics)


def run_one(features, name):
    m, truth = load()
    f = build_features(m).reset_index(drop=True)
    train = f.timestamp_utc.isin(truth[truth.split == "train"].timestamp_utc)

    model = IsolationForest(n_estimators=200, random_state=42)
    model.fit(f.loc[train, features])
    score = -model.score_samples(f[features])  # grand = anormal

    # seuil = quantile du score train qui donne le meilleur F1 sur le train
    scored = []
    for q in [0.90, 0.95, 0.97, 0.98, 0.99, 0.995, 0.999]:
        threshold = float(pd.Series(score[train]).quantile(q))
        d = join_truth(f, truth, score > threshold)
        scored.append((f1_score(d[d.split == "train"]), threshold, q))
    _, threshold, q = max(scored)
    print(f"Seuil choisi sur le train : quantile {q}")
    d = join_truth(f, truth, score > threshold)

    return pd.concat([metrics(d, name),
                      metrics(add_rules(d, f), name + "+regles")])


def run():
    """Deux variantes : avec et sans la valeur brute (effet du cycle jour/nuit)."""
    no_val = [x for x in FEATURES if not x.endswith("_val")]
    return pd.concat([run_one(FEATURES, "iforest"),
                      run_one(no_val, "iforest_sans_val")])


if __name__ == "__main__":
    table = run()
    (ROOT / "docs/reports").mkdir(parents=True, exist_ok=True)
    table.to_csv(ROOT / "docs/reports/metrics_iforest.csv", index=False)
    print(table.to_string(index=False))
