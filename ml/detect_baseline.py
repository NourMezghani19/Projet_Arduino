"""Étape 1.2 : z-score glissant et IQR. Seuils choisis sur le train seulement."""
from common import (ROOT, SENSORS, add_rules, build_features, f1_score,
                    join_truth, load, metrics, zscore)
import pandas as pd


def run():
    m, truth = load()
    f = build_features(m).reset_index(drop=True)
    train = f.timestamp_utc.isin(truth[truth.split == "train"].timestamp_utc)

    def best(score_to_flags, grid):
        scored = []
        for k in grid:
            d = join_truth(f, truth, score_to_flags(k))
            scored.append((f1_score(d[d.split == "train"]), k))
        k = max(scored)[1]
        return k, join_truth(f, truth, score_to_flags(k))

    z = zscore(f)
    k_z, d_z = best(lambda k: z > k, [3, 4, 5, 6, 8, 10, 15, 20])

    def iqr_flags(k):
        flags = pd.Series(False, index=f.index)
        for s in SENSORS:
            ecart = f[f"{s}_ecart"]
            q1, q3 = ecart[train].quantile([0.25, 0.75])
            flags |= (ecart < q1 - k * (q3 - q1)) | (ecart > q3 + k * (q3 - q1))
        return flags

    k_iqr, d_iqr = best(iqr_flags, [1.5, 2, 3, 4, 5, 6, 8, 10])
    print(f"Seuils choisis sur le train : z={k_z}, k_IQR={k_iqr}")
    return pd.concat([metrics(d_z, "zscore"), metrics(d_iqr, "iqr"),
                      metrics(add_rules(d_z, f), "zscore+regles")])


if __name__ == "__main__":
    table = run()
    (ROOT / "docs/reports").mkdir(parents=True, exist_ok=True)
    table.to_csv(ROOT / "docs/reports/metrics_baseline.csv", index=False)
    print(table.to_string(index=False))
