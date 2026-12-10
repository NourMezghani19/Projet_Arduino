# EcoStream, Bloc 3 (à fusionner dans README.md)

## Installation
    cp .env.example .env      # puis remplir
    bash infra/install.sh

## Utilisation
    python ml/inject_anomalies.py     # données synthétiques + vérité terrain
    python ml/detect_baseline.py      # z-score / IQR
    python ml/detect_iforest.py       # Isolation Forest
    python ml/publish_alerts.py       # alertes temps réel
    docker compose exec airflow airflow dags test ecostream_daily AAAA-MM-JJ
    python -m pytest -q tests

## Limites
- Évaluation faite sur des données synthétiques.
- La dérive progressive est mal détectée par les méthodes testées.
