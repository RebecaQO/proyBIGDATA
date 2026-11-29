#!/usr/bin/env bash
set -euo pipefail

uso() {
  cat <<'EOF'
Uso: ./scripts/stop.sh [--help]

Detiene todos los contenedores de la plataforma en esta VM sin borrar datos persistentes.
EOF
}

if [[ "${1:-}" == "--help" || "${1:-}" == "-h" ]]; then
  uso
  exit 0
fi

RAIZ="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$RAIZ"

docker compose --profile core --profile serving --profile tools --profile extras down
echo "Servicios detenidos (datos conservados)."
