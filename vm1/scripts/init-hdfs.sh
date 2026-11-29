#!/usr/bin/env bash
set -euo pipefail

uso() {
  cat <<'EOF'
Uso: ./scripts/init-hdfs.sh [--help]

Crea la estructura base de directorios en HDFS (/landing/csv, /landing/json,
/spark/jars, /user/hadoop, /tmp) con los permisos adecuados. Idempotente.
EOF
}

if [[ "${1:-}" == "--help" || "${1:-}" == "-h" ]]; then
  uso
  exit 0
fi

RAIZ="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$RAIZ"

echo "Inicializando directorios en HDFS..."
docker compose exec -T namenode bash -c "
  hdfs dfs -mkdir -p /landing/csv /landing/json /spark/jars /user/hadoop /tmp &&
  hdfs dfs -chmod 1777 /tmp &&
  hdfs dfs -chmod 755 /landing /landing/csv /landing/json /spark /spark/jars /user/hadoop
"
echo "Directorios HDFS inicializados correctamente."
