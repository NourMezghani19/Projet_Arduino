# EcoStream : surveillance environnementale intelligente

Projet M2 Data Management & IA (ECE Paris). Chaîne IoT temps réel :
ESP32 → MQTT (Mosquitto sur Raspberry Pi 4) → Kafka → traitement Python → PostgreSQL → Grafana,
avec détection d'anomalies (z-score, IQR, Isolation Forest) et un DAG Airflow quotidien.

Architecture détaillée : `docs/architecture.md`. Contrat de données : `docs/contrat.md`.
Sécurité : `docs/securite.md`.

## Stations
| Station | Matériel | Données |
|---|---|---|
| station-01 | ESP32-S3 (`esp32/firmware/firmware.ino`) | capteur émulé (`source = synthetic`), même contrat JSON qu'un BME280 |
| station-02 | simulateur Python (`esp32/simulator.py`) | données synthétiques |

Variantes du firmware : `esp32/firmware_bme280/` (capteur BME280 réel) et
`esp32/firmware_mpu6050/` (température réelle du MPU-6050).

## Prérequis
- Docker Desktop, Python 3.10+, Git (Git Bash sous Windows)
- Arduino IDE : carte « ESP32S3 Dev Module », USB CDC On Boot = Enabled, bibliothèque ArduinoJson
- Raspberry Pi 4 avec Raspberry Pi OS Lite 64 bits (Mosquitto + pont)

## Installation
```bash
git clone https://github.com/NourMezghani19/Projet_Arduino.git
cd Projet_Arduino
cp .env.example .env        # puis remplacer les mots de passe
bash infra/install.sh       # venv, dépendances, Mosquitto, Docker, topics, jeu synthétique
```
ESP32 : ouvrir `esp32/firmware/firmware.ino`, remplir le bloc « À MODIFIER », téléverser.

## Lancement (un terminal par commande, venv activé)
```bash
source .venv/Scripts/activate          # Windows Git Bash (Linux : .venv/bin/activate)
python mqtt-bridge/mqtt-bridge.py      # pont MQTT -> Kafka (sur le Pi en production)
python -m streaming.consumer           # validation, fenêtres 1/5 min, PostgreSQL
python ml/publish_alerts.py            # détection d'anomalies temps réel
python esp32/simulator.py              # station-02
```
- Grafana : http://localhost:3000 (importer `dashboard/ecostream-dashboard.json`)
- Airflow : http://localhost:8085 (DAG `ecostream_daily`)

## Démonstrations
```bash
python tests/send_test_messages.py      # 10 scénarios qualité (doublon, retard, plage, ordre...)
python -m streaming.replay --reinsert   # rejeu Kafka + preuve d'idempotence
python tests/campagne.py 25             # débit, latence p50/p95, pertes, doublons
docker compose -f infra/docker-compose.yml --env-file .env exec airflow \
  airflow dags test ecostream_daily AAAA-MM-JJ
```

## IA
```bash
python ml/inject_anomalies.py           # 24 h x 2 stations, anomalies étiquetées (vérité terrain)
python ml/detect_baseline.py            # z-score glissant, IQR (+ règles)
python ml/detect_iforest.py             # Isolation Forest (avec / sans valeur brute)
```
Résultats : `docs/reports/metrics_baseline.csv`, `docs/reports/metrics_iforest.csv`.

## Tests
```bash
python -m pytest -q tests                                   # tests unitaires
export ECOSTREAM_DSN=postgresql://ecostream:MDP@localhost:5432/ecostream_db
python -m pytest -q tests                                   # + test d'intégration Airflow
```

## Arborescence
| Dossier | Contenu |
|---|---|
| `esp32/` | firmwares ESP32 et simulateur |
| `mqtt-bridge/` | pont MQTT → Kafka |
| `streaming/` | validation, consumer, accès PostgreSQL, rejeu |
| `schemas/` | contrat JSON versionné |
| `ml/` | génération d'anomalies, détecteurs, alertes temps réel |
| `airflow/` | Dockerfile et DAG quotidien |
| `database/` | schéma SQL |
| `dashboard/` | tableau de bord Grafana |
| `infra/` | docker-compose, Mosquitto, scripts d'installation |
| `tests/` | tests, scénarios qualité, campagne de mesure |
| `datasets/` | jeu synthétique étiqueté et vérité terrain |
| `docs/` | architecture, contrat, sécurité, résultats |

## Limites
- Pas de capteur BME280 disponible : mesures émulées sur l'ESP32, comme le permet le sujet.
- Évaluation IA sur données synthétiques ; la dérive lente est mal détectée par le z-score.
- Un seul broker Kafka (pas de haute disponibilité), MQTT et Kafka sans TLS.
- Airflow en mode standalone (démonstration).
