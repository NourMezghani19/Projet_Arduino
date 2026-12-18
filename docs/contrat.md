# Contrat de données EcoStream (version 1.0)

Fichier de référence : `schemas/measurement_v1.json` (JSON Schema 2020-12).
Chaque message MQTT publié sur `env/stations/<station_id>/measurements` respecte ce contrat.

| Champ | Type | Unité / valeurs | Obligatoire | Rôle |
|---|---|---|---|---|
| event_id | UUID v4 | - | oui | identifiant unique, clé de déduplication |
| schema_version | chaîne | "1.0" | oui | version du contrat |
| station_id | chaîne | ex. station-01 | oui | station émettrice, clé Kafka |
| timestamp_utc | ISO 8601 UTC | ex. 2026-12-18T10:00:00Z | oui | heure d'acquisition (heure événement) |
| temperature_c | nombre ou null | °C, plage -40 à 60 | oui | température |
| humidity_pct | nombre ou null | %, plage 0 à 100 | oui | humidité relative |
| pressure_hpa | nombre ou null | hPa, plage 870 à 1085 | oui | pression atmosphérique |
| pm25_ugm3 | nombre ou null | µg/m3, 0 à 1000 | non | particules fines (pas de capteur : null) |
| source | chaîne | sensor ou synthetic | oui | mesure réelle ou simulée |
| quality_flag | chaîne | ok, missing, suspect | oui | qualité déclarée par la station |
| seq | entier ≥ 0 | - | non | compteur par station, sert à mesurer les pertes |

## Règles de qualité (streaming/Validation.py)

| Contrôle | Règle | Motif de rejet |
|---|---|---|
| Schéma | champs, types, valeurs autorisées, aucun champ inconnu | schema |
| Valeurs manquantes | une valeur null doit être accompagnée de quality_flag = missing | schema |
| Valeurs incohérentes | hors des plages plausibles ci-dessus | plage |
| Retard | timestamp_utc plus vieux que 300 s par rapport à l'heure de traitement | retard |
| Doublons | event_id déjà vu (re-publication MQTT QoS 1) | doublon |
| Ordre temporel | plus ancien que le dernier message accepté pour la même station | ordre |

Chaque rejet est compté (compteurs affichés par le consumer), journalisé et enregistré dans la
table `rejected_events` avec son motif et le message brut.

## Horodatages

- `timestamp_utc` : heure d'acquisition, donnée par la station (NTP sur l'ESP32).
- `ingest_time` (PostgreSQL) : heure d'enregistrement en base.
- Latence de bout en bout = `ingest_time - timestamp_utc` (+ rafraîchissement Grafana).

## Historique des versions

| Version | Date | Changement |
|---|---|---|
| 1.0 | 07/12/2026 | contrat initial |
| 1.0 (révision) | 18/12/2026 | ajout du champ optionnel `seq` (rétrocompatible) et de la règle d'ordre temporel |

Une modification non rétrocompatible (champ renommé ou supprimé) donnerait une version 2.0, avec
un nouveau fichier `measurement_v2.json` ; le consumer choisirait le schéma selon `schema_version`.
