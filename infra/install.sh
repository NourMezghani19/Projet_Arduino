#!/usr/bin/env bash
# Installation EcoStream depuis un dépôt fraîchement cloné (Git Bash, Linux ou macOS)
set -euo pipefail
cd "$(dirname "$0")/.."

# 1. Fichier de configuration local (jamais versionné)
[ -f .env ] || { cp .env.example .env; echo "Remplissez .env (mots de passe) puis relancez."; exit 1; }

# 2. Environnement Python
python -m venv .venv 2>/dev/null || python3 -m venv .venv
if [ -f .venv/Scripts/activate ]; then source .venv/Scripts/activate; else source .venv/bin/activate; fi
pip install -r requirements.txt

# 3. Mot de passe Mosquitto (créé à partir du .env, jamais versionné)
set -a; source .env; set +a
if [ ! -s infra/mosquitto/passwd ]; then
  touch infra/mosquitto/passwd
  MSYS_NO_PATHCONV=1 docker run --rm -v "$(pwd)/infra/mosquitto:/mosquitto/config" eclipse-mosquitto:2 \
    mosquitto_passwd -b /mosquitto/config/passwd "$MQTT_USERNAME" "$MQTT_PASSWORD"
fi

# 4. Conteneurs : Mosquitto, Kafka, PostgreSQL, Grafana, Airflow
docker compose -f infra/docker-compose.yml --env-file .env up -d --build

# 5. Topics Kafka (attendre que Kafka soit prêt)
sleep 15
for t in environment.raw environment.clean environment.alerts; do
  docker exec ecostream-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 \
    --create --if-not-exists --topic "$t" --partitions 2 --replication-factor 1
done

# 6. Jeu de données synthétique étiqueté (vérité terrain)
python ml/inject_anomalies.py

echo "Installation terminée. Voir README.md, section Lancement."
