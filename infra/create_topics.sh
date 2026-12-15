#!/usr/bin/env bash
# =====================================================================
#  Cree les 4 topics EcoStream (raw, clean, alerts + rejects pour les compteurs de rejets). Relancable sans risque (--if-not-exists).
#  Usage (depuis la racine du depot, Kafka demarre) :
#    bash infra/create_topics.sh
# =====================================================================
set -euo pipefail

CONTAINER="${KAFKA_CONTAINER:-ecostream-kafka}"
BOOTSTRAP="localhost:9092"          # adresse vue depuis l'interieur du conteneur
PARTITIONS="${KAFKA_PARTITIONS:-2}" # 1 partition par station logique (cle = station_id)
REPLICATION=1                       # un seul broker : OK en labo, pas en production
TOPICS="environment.raw environment.clean environment.alerts environment.rejects"
KBIN="/opt/kafka/bin"

if ! docker ps --format '{{.Names}}' | grep -qx "$CONTAINER"; then
  echo "ERREUR : le conteneur $CONTAINER ne tourne pas."
  echo "Lancer d'abord : docker compose --env-file .env -f infra/docker-compose.yml up -d"
  exit 1
fi

echo "Attente de Kafka..."
for i in $(seq 1 30); do
  if docker exec "$CONTAINER" "$KBIN/kafka-broker-api-versions.sh" --bootstrap-server "$BOOTSTRAP" >/dev/null 2>&1; then
    break
  fi
  if [ "$i" -eq 30 ]; then
    echo "ERREUR : Kafka ne repond pas apres 60 s (voir : docker logs $CONTAINER)"
    exit 1
  fi
  sleep 2
done

for topic in $TOPICS; do
  docker exec "$CONTAINER" "$KBIN/kafka-topics.sh" --bootstrap-server "$BOOTSTRAP" \
    --create --if-not-exists --topic "$topic" \
    --partitions "$PARTITIONS" --replication-factor "$REPLICATION"
  echo "OK : $topic"
done

echo
echo "== Topics existants =="
docker exec "$CONTAINER" "$KBIN/kafka-topics.sh" --bootstrap-server "$BOOTSTRAP" --list
echo
echo "== Detail de environment.raw =="
docker exec "$CONTAINER" "$KBIN/kafka-topics.sh" --bootstrap-server "$BOOTSTRAP" --describe --topic environment.raw
