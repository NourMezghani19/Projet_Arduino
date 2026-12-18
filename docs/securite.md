# Politique de sécurité et des secrets

## Secrets
- Tous les mots de passe sont dans `.env`, jamais dans le code. `.env.example` sert de modèle
  sans vrai mot de passe.
- `.env`, `infra/mosquitto/passwd` et `esp32/firmware/secrets.h` sont exclus par `.gitignore`.
- Dans le firmware ESP32, les identifiants Wi-Fi/MQTT sont remplacés par des valeurs factices
  avant chaque `git push`.
- Le fichier de mots de passe Mosquitto est généré à l'installation (`infra/install.sh`).

## Comptes de service
| Service | Compte | Droits |
|---|---|---|
| Mosquitto | ecostream_user | publication / abonnement, accès anonyme interdit |
| PostgreSQL | ecostream | propriétaire de la base ecostream_db uniquement |
| Grafana | admin | administration du tableau de bord |
| Airflow | admin (mode standalone) | démonstration uniquement |

## Données
- Données environnementales uniquement, aucune donnée personnelle.
- Conservation : Kafka 7 jours (valeur par défaut), PostgreSQL pour la durée du projet.

## Modèle de menace simplifié
| Menace | Mesure en place | Limite |
|---|---|---|
| Appareil inconnu qui publie des données | authentification MQTT | mot de passe transmis en clair (pas de TLS) |
| Message falsifié ou malformé | validation stricte du schéma, rejets journalisés | pas de signature des messages |
| Fuite de mots de passe via Git | .env et passwd ignorés | historique Git à nettoyer si un secret a déjà été poussé |
| Saturation du broker | réseau local fermé | pas de limitation de débit |

Améliorations possibles (tâche optionnelle O5) : TLS sur MQTT (port 8883), ACL Mosquitto par
topic, authentification SASL sur Kafka.
