#!/usr/bin/env bash
set -euo pipefail

uso() {
  cat <<'EOF'
Uso: ./scripts/create-kafka-topics.sh [--help]

Crea los tópicos Kafka eventos-judiciales y eventos-judiciales-dlq
(3 particiones, factor de replicación 3). Idempotente.
EOF
}

if [[ "${1:-}" == "--help" || "${1:-}" == "-h" ]]; then
  uso
  exit 0
fi

RAIZ="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$RAIZ"
# shellcheck disable=SC1091
source "$RAIZ/.env"

for topic in eventos-judiciales eventos-judiciales-dlq; do
  docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh \
    --bootstrap-server "${VM1_IP}:9092" \
    --create --if-not-exists \
    --topic "$topic" \
    --partitions 3 \
    --replication-factor 3
done

echo "Tópicos Kafka actuales:"
docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server "${VM1_IP}:9092" --list
