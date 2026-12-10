#!/usr/bin/env bash
# Installation depuis un dépôt fraîchement cloné
set -euo pipefail
cd "$(dirname "$0")/.."
[ -f .env ] || { cp .env.example .env; echo "Remplissez .env puis relancez."; exit 1; }
python3 -m venv .venv
.venv/bin/pip install -r requirements-bloc3.txt
.venv/bin/python ml/inject_anomalies.py
docker compose up -d --build
