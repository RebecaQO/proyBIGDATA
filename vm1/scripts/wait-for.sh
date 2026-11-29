#!/usr/bin/env bash
set -euo pipefail

uso() {
  cat <<'EOF'
Uso: ./scripts/wait-for.sh <host:puerto> [timeout_segundos] [--help]

Espera hasta que el endpoint TCP <host:puerto> acepte conexiones o venza el timeout
(por defecto 120 segundos).
EOF
}

if [[ "${1:-}" == "--help" || "${1:-}" == "-h" || $# -lt 1 ]]; then
  uso
  [[ $# -lt 1 ]] && exit 1
  exit 0
fi

TARGET="$1"
TIMEOUT="${2:-120}"
HOST="${TARGET%:*}"
PORT="${TARGET#*:}"

INICIO=$(date +%s)
echo "Esperando a ${HOST}:${PORT} (timeout ${TIMEOUT}s)..."
while ! nc -z -w 2 "$HOST" "$PORT" >/dev/null 2>&1; do
  AHORA=$(date +%s)
  if (( AHORA - INICIO >= TIMEOUT )); then
    echo "ERROR: Timeout esperando a ${HOST}:${PORT} después de ${TIMEOUT}s." >&2
    exit 1
  fi
  sleep 2
done

echo "OK: ${HOST}:${PORT} disponible."
