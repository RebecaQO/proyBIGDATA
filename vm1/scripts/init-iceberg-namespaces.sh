#!/usr/bin/env bash
set -euo pipefail

uso() {
  cat <<'EOF'
Uso: ./scripts/init-iceberg-namespaces.sh [--help]

Crea los esquemas iceberg.silver e iceberg.gold en Trino apuntando a
s3a://silver/ y s3a://gold/ respectivamente. Idempotente.
EOF
}

if [[ "${1:-}" == "--help" || "${1:-}" == "-h" ]]; then
  uso
  exit 0
fi

RAIZ="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$RAIZ"

docker compose exec -T trino-coordinator trino --execute "
  CREATE SCHEMA IF NOT EXISTS iceberg.silver WITH (location = 's3a://silver/');
  CREATE SCHEMA IF NOT EXISTS iceberg.gold WITH (location = 's3a://gold/');
  SHOW SCHEMAS IN iceberg;
"
echo "Esquemas Iceberg inicializados."
