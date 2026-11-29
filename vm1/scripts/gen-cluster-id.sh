#!/usr/bin/env bash
set -euo pipefail

uso() {
  cat <<'EOF'
Uso: ./scripts/gen-cluster-id.sh [--help]

Genera un KAFKA_CLUSTER_ID válido (UUID base64 de 22 caracteres) usando
kafka-storage.sh random-uuid y lo registra en .env si está vacío.
EOF
}

if [[ "${1:-}" == "--help" || "${1:-}" == "-h" ]]; then
  uso
  exit 0
fi

RAIZ="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
ENV_FILE="$RAIZ/.env"
[[ -f "$ENV_FILE" ]] || { echo "ERROR: Falta $ENV_FILE (copia .env.example a .env)." >&2; exit 1; }

CLUSTER_ID=$(docker run --rm apache/kafka:4.1.1 /opt/kafka/bin/kafka-storage.sh random-uuid | tr -d '\r\n')
echo "KAFKA_CLUSTER_ID generado: $CLUSTER_ID"

if grep -qE '^KAFKA_CLUSTER_ID=' "$ENV_FILE"; then
  sed -i "s|^KAFKA_CLUSTER_ID=.*|KAFKA_CLUSTER_ID=${CLUSTER_ID}|" "$ENV_FILE"
else
  echo "KAFKA_CLUSTER_ID=${CLUSTER_ID}" >> "$ENV_FILE"
fi

echo "Actualizado en $ENV_FILE. Copia exactamente este valor al .env de VM2 y VM3."
