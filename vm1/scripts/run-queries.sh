#!/usr/bin/env bash
set -euo pipefail

uso() {
  cat <<'EOF'
Uso: ./scripts/run-queries.sh [--help]

Ejecuta las 10 consultas analíticas de queries/analiticas.sql contra Trino
y guarda los resultados en ../evidencias/queries_resultados.txt.
EOF
}

if [[ "${1:-}" == "--help" || "${1:-}" == "-h" ]]; then
  uso
  exit 0
fi

RAIZ="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
EVID_DIR="$(cd "$RAIZ/.." && pwd)/evidencias"
mkdir -p "$EVID_DIR"
cd "$RAIZ"

SQL_FILE="$RAIZ/queries/analiticas.sql"
[[ -f "$SQL_FILE" ]] || { echo "ERROR: Falta $SQL_FILE" >&2; exit 1; }

OUT_FILE="$EVID_DIR/queries_resultados.txt"
echo "Ejecutando consultas analíticas en Trino..."
docker compose exec -T trino-coordinator trino --output-format ALIGNED < "$SQL_FILE" | tee "$OUT_FILE"
echo "Resultados guardados en $OUT_FILE"
