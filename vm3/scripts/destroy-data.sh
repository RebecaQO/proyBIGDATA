#!/usr/bin/env bash
set -euo pipefail

uso() {
  cat <<'EOF'
Uso: ./scripts/destroy-data.sh [--yes] [--help]

Detiene los contenedores y ELIMINA todos los datos persistentes locales
(kafka, minio, postgres, hdfs, yarn, superset/home, trino).
Requiere confirmación interactiva salvo que se pase --yes.
EOF
}

CONFIRMAR=0
while [[ $# -gt 0 ]]; do
  case "$1" in
    --help|-h) uso; exit 0 ;;
    --yes) CONFIRMAR=1; shift ;;
    *) echo "Opción desconocida: $1" >&2; uso; exit 1 ;;
  esac
done

RAIZ="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$RAIZ"

if [[ "$CONFIRMAR" -ne 1 ]]; then
  read -r -p "ATENCIÓN: Se borrarán todos los datos locales en $RAIZ. ¿Continuar? [escriba 'BORRAR']: " RESP
  if [[ "$RESP" != "BORRAR" ]]; then
    echo "Operación cancelada."
    exit 0
  fi
fi

docker compose --profile core --profile serving --profile tools --profile extras down -v || true
sudo rm -rf "$RAIZ/kafka/data"/* "$RAIZ/minio/data"/* "$RAIZ/postgres/data"/* \
            "$RAIZ/hdfs/namenode"/* "$RAIZ/hdfs/datanode"/* \
            "$RAIZ/yarn/nm-local"/* "$RAIZ/yarn/nm-logs"/* \
            "$RAIZ/superset/home"/* "$RAIZ/trino/data"/* 2>/dev/null || true

echo "Datos locales eliminados."
