# Tests de résilience (M9) : à remplir pendant la campagne

Date : ...   Durée de la campagne : ... min   Stations : station-01 (ESP32), station-02 (simulateur)

| Événement | Heure (début) | Durée | Reprise après (s) | Pertes (seq) | Doublons |
|---|---|---|---|---|---|
| Coupure Wi-Fi de l'ESP32 | | 1 min | | | |
| Redémarrage de Mosquitto | | - | | | |
| Arrêt du consumer | | 1 min | | 0 attendu | 0 attendu |

## Résultats de la campagne de 25 min (copier depuis campagne.txt et latence_base.txt)
| Mesure | Valeur | Objectif |
|---|---|---|
| Messages uniques | | - |
| Débit (msg/s) | | environ 0,67 pour 2 stations à 3 s |
| Latence acquisition → Kafka p50 / p95 (s) | | p95 < 5 s |
| Latence acquisition → base p50 / p95 (s) | | p95 < 5 s |
| Pertes (seq) | | 0 |
| Doublons reçus / éliminés | | tous éliminés |

## Analyse
- Coupure Wi-Fi : ...
- Redémarrage de Mosquitto : ...
- Arrêt du consumer : Kafka a conservé les messages ; reprise au dernier offset validé.
