#!/usr/bin/env bash
set -euo pipefail

uso() {
  cat <<'EOF'
Uso: ./scripts/start.sh <core|serving|all> [--help]

Levanta los servicios del perfil indicado con docker compose y espera
a que sus healthchecks reporten estado healthy.
EOF
}

if [[ "${1:-}" == "--help" || "${1:-}" == "-h" || $# -lt 1 ]]; then
  uso
  [[ $# -lt 1 ]] && exit 1
  exit 0
fi

PERFIL="$1"
RAIZ="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$RAIZ"

[[ -f "$RAIZ/.env" ]] || { echo "ERROR: Falta .env. Copia .env.example a .env." >&2; exit 1; }

case "$PERFIL" in
  core)
    docker compose --profile core up -d
    ;;
  serving)
    docker compose --profile serving up -d
    ;;
  all)
    docker compose --profile core --profile serving --profile tools up -d
    ;;
  *)
    echo "ERROR: Perfil inválido '$PERFIL'. Usa core, serving o all." >&2
    exit 1
    ;;
esac

echo "Esperando healthchecks de los contenedores activos..."
TIMEOUT=180
INICIO=$(date +%s)
while true; do
  UNHEALTHY=$(docker ps --filter "label=project=judicial-bigdata" --format "{{.Names}} {{.Status}}" | grep -E "starting|unhealthy" || true)
  if [[ -z "$UNHEALTHY" ]]; then
    echo "Todos los servicios activos están saludables."
    break
  fi
  AHORA=$(date +%s)
  if (( AHORA - INICIO >= TIMEOUT )); then
    echo "ADVERTENCIA: Algunos servicios siguen iniciando o no están saludables:" >&2
    echo "$UNHEALTHY" >&2
    exit 1
  fi
  sleep 5
done
