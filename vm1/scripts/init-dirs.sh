#!/usr/bin/env bash
set -euo pipefail

uso() {
  cat <<'EOF'
Uso: ./scripts/init-dirs.sh [--help]

Crea los directorios de persistencia (bind mounts) requeridos por esta VM
con los permisos y propietarios adecuados (Kafka 1000, Postgres 999, Hadoop 1000).
EOF
}

if [[ "${1:-}" == "--help" || "${1:-}" == "-h" ]]; then
  uso
  exit 0
fi

RAIZ="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
ENV_FILE="$RAIZ/.env"
VM_ID="1"
if [[ -f "$ENV_FILE" ]]; then
  # shellcheck disable=SC1090
  source "$ENV_FILE"
fi

echo "Inicializando directorios de datos para VM${VM_ID}..."

mkdir -p "$RAIZ/kafka/data" \
         "$RAIZ/hdfs/datanode" \
         "$RAIZ/yarn/nm-local" \
         "$RAIZ/yarn/nm-logs" \
         "$RAIZ/trino/data"

sudo chown -R 1000:1000 "$RAIZ/kafka/data" "$RAIZ/hdfs/datanode" "$RAIZ/yarn/nm-local" "$RAIZ/yarn/nm-logs" "$RAIZ/trino/data"

if [[ "${VM_ID}" == "1" ]]; then
  mkdir -p "$RAIZ/minio/data" \
           "$RAIZ/postgres/data" \
           "$RAIZ/hdfs/namenode" \
           "$RAIZ/superset/home" \
           "$RAIZ/jars/hive" \
           "$RAIZ/jars/spark" \
           "$RAIZ/data/muestras"

  sudo chown -R 1000:1000 "$RAIZ/hdfs/namenode" "$RAIZ/minio/data" "$RAIZ/superset/home"
  sudo chown -R 999:999 "$RAIZ/postgres/data"
fi

echo "Directorios inicializados correctamente."
