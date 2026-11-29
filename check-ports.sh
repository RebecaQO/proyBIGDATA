#!/usr/bin/env bash
set -euo pipefail

uso() {
  cat <<'EOF'
Uso: ./check-ports.sh [--help]

Verifica que no existan puertos publicados duplicados dentro de cada archivo
docker-compose.yml (vm1, vm2 y vm3).
EOF
}

if [[ "${1:-}" == "--help" || "${1:-}" == "-h" ]]; then
  uso
  exit 0
fi

RAIZ="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ERROR=0

for vm in vm1 vm2 vm3; do
  COMPOSE="$RAIZ/$vm/docker-compose.yml"
  if [[ ! -f "$COMPOSE" ]]; then
    echo "OMITIDO: $COMPOSE no existe todavía."
    continue
  fi
  # Extraer puertos host publicados en formato "${SELF_IP}:PUERTO:..." o "IP:PUERTO:..." o "PUERTO:..."
  PUERTOS=$(grep -E ':[0-9]{2,5}:[0-9]{2,5}' "$COMPOSE" | sed -E 's/.*:([0-9]{2,5}):[0-9]{2,5}.*/\1/' | sort)
  DUPLICADOS=$(echo "$PUERTOS" | uniq -d || true)
  if [[ -n "$DUPLICADOS" ]]; then
    echo "ERROR: Puertos duplicados en $COMPOSE:"
    echo "$DUPLICADOS"
    ERROR=1
  else
    echo "OK: Sin puertos duplicados en $vm/docker-compose.yml"
  fi
done

exit "$ERROR"
