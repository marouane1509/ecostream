#!/usr/bin/env bash
# =====================================================================
#  Rejeu methode 3 : remettre un groupe de consommateurs au debut d'un topic.
#  Le groupe doit etre ARRETE (aucun consommateur actif), sinon Kafka refuse.
#
#  Usage :
#    bash infra/reset_offsets.sh <groupe> [topic] [--execute]
#  Sans --execute : simulation (affiche les nouveaux offsets sans rien changer).
#
#  Demo soutenance :
#    1. arreter le consommateur de R4
#    2. bash infra/reset_offsets.sh <groupe_R4> environment.raw            (simulation)
#    3. bash infra/reset_offsets.sh <groupe_R4> environment.raw --execute
#    4. relancer le consommateur de R4 -> il retraite tout l'historique
#       (l'aval doit ignorer les doublons grace a event_id)
# =====================================================================
set -euo pipefail

if [ $# -lt 1 ]; then
  echo "Usage : bash infra/reset_offsets.sh <groupe> [topic] [--execute]"
  echo
  echo "Groupes existants :"
  docker exec "${KAFKA_CONTAINER:-ecostream-kafka}" /opt/kafka/bin/kafka-consumer-groups.sh \
    --bootstrap-server localhost:9092 --list
  exit 1
fi

GROUP="$1"
TOPIC="${2:-environment.raw}"
MODE="--dry-run"
[ "${3:-}" = "--execute" ] && MODE="--execute"

CONTAINER="${KAFKA_CONTAINER:-ecostream-kafka}"
KBIN="/opt/kafka/bin"

echo "== Etat actuel du groupe $GROUP =="
docker exec "$CONTAINER" "$KBIN/kafka-consumer-groups.sh" --bootstrap-server localhost:9092 \
  --describe --group "$GROUP" || true

echo
echo "== Remise au debut de $TOPIC ($MODE) =="
docker exec "$CONTAINER" "$KBIN/kafka-consumer-groups.sh" --bootstrap-server localhost:9092 \
  --group "$GROUP" --topic "$TOPIC" --reset-offsets --to-earliest "$MODE"

if [ "$MODE" = "--dry-run" ]; then
  echo
  echo "Simulation seulement. Ajouter --execute pour appliquer."
fi
