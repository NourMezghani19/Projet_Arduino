#!/usr/bin/env bash
# Crée les 3 topics Kafka du projet puis les affiche
for t in environment.raw environment.clean environment.alerts; do
  docker exec ecostream-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 \
    --create --if-not-exists --topic "$t" --partitions 2 --replication-factor 1
done
docker exec ecostream-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe
