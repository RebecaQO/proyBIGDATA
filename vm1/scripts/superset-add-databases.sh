#!/usr/bin/env bash
set -euo pipefail

uso() {
  cat <<'EOF'
Uso: ./scripts/superset-add-databases.sh [--help]

Registra la conexión Trino (trino://admin@${VM1_IP}:8080/iceberg/gold)
en Apache Superset. Idempotente.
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

docker compose exec -T superset superset set-database-uri \
  -d "Trino Judicial Gold" \
  -u "trino://admin@${VM1_IP}:8080/iceberg/gold"

echo "Conexión 'Trino Judicial Gold' registrada en Superset."
