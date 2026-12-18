# Architecture EcoStream

```
station-01 : ESP32-S3 (capteur émulé, ou BME280)      station-02 : simulateur Python
        │  Wi-Fi, MQTT QoS 1, JSON                              │
        └──────────────────────┬────────────────────────────────┘
                               ▼
        Raspberry Pi 4 : Mosquitto (authentification) + pont MQTT → Kafka
                               ▼
        Apache Kafka (KRaft) : topic environment.raw   [rejeu possible]
                               ▼
        streaming/consumer.py (permanent) : validation, déduplication, ordre,
        fenêtres glissantes 1 min / 5 min
             │                    │                         │
     environment.clean    environment.alerts        PostgreSQL (measurements, rolling_stats,
                                  ▲                  alerts, rejected_events)
        ml/publish_alerts.py : z-score + règles ─────────────┘          │
                                                                    Grafana
        Apache Airflow (DAG quotidien) : qualité → agrégation → évaluation → rapport
```

## Choix techniques

| Composant | Choix | Pourquoi |
|---|---|---|
| Collecte | MQTT (Mosquitto) | protocole léger pour microcontrôleurs, QoS 1 = au moins une fois |
| Broker sur Raspberry Pi 4 | imposé par le sujet | passerelle de terrain, faible consommation |
| Transport | Kafka (KRaft, sans ZooKeeper) | historique durable, rejeu, découplage producteurs / consommateurs |
| Clé Kafka | station_id | ordre garanti par station (même partition) |
| Traitement | Python (confluent-kafka) | consommateur permanent, commit manuel des offsets |
| Stockage | PostgreSQL 16 | SQL, contraintes d'unicité (idempotence), connecteur Grafana natif |
| Visualisation | Grafana | tableaux temps réel sur PostgreSQL |
| Orchestration | Airflow | tâches finies et planifiées, relance, historique ; ne remplace pas le consumer |
| IA | z-score glissant, IQR, Isolation Forest | référence statistique robuste vs modèle non supervisé |

## Placement des services

| Machine | Services |
|---|---|
| Raspberry Pi 4 | Mosquitto, pont MQTT → Kafka (services systemd) |
| PC (Docker) | Kafka, PostgreSQL, Grafana, Airflow ; consumer et détecteur en Python |

Kafka et Airflow ne sont pas sur le Pi : la JVM de Kafka et Airflow demandent plusieurs Go de RAM
(mesure `free -h` du Pi à mettre dans le rapport). Le sujet autorise une machine distincte si c'est
justifié.

## Garanties de livraison

- MQTT QoS 1 : un message peut arriver deux fois, jamais zéro tant que la session existe.
- Déduplication par `event_id` dans le validateur + `ON CONFLICT (event_id) DO NOTHING` en base.
- Offsets Kafka validés après traitement : un arrêt du consumer ne perd rien, il reprend où il
  s'était arrêté.
- Résultat : chaque mesure est enregistrée une seule fois en base (« effectivement une fois »).
