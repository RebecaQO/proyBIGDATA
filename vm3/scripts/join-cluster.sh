#!/usr/bin/env bash
set -euo pipefail

uso() {
  cat <<'EOF'
Uso: ./scripts/join-cluster.sh <core|serving> [--help]

Espera a que los puertos requeridos en VM1 estén disponibles antes de
levantar el perfil indicado en esta VM trabajadora.
EOF
}

if [[ "${1:-}" == "--help" || "${1:-}" == "-h" || $# -lt 1 ]]; then
  uso
  [[ $# -lt 1 ]] && exit 1
  exit 0
fi

PERFIL="$1"
RAIZ="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
# shellcheck disable=SC1091
source "$RAIZ/.env"

case "$PERFIL" in
  core)
    "$RAIZ/scripts/wait-for.sh" "${VM1_IP}:8020" 180
    "$RAIZ/scripts/wait-for.sh" "${VM1_IP}:9870" 180
    "$RAIZ/scripts/wait-for.sh" "${VM1_IP}:8090" 180
    ;;
  serving)
    "$RAIZ/scripts/wait-for.sh" "${VM1_IP}:9083" 180
    "$RAIZ/scripts/wait-for.sh" "${VM1_IP}:8080" 180
    ;;
  *)
    echo "ERROR: Perfil inválido '$PERFIL'. Usa core o serving." >&2
    exit 1
    ;;
esac

echo "VM1 lista para perfil '$PERFIL'."
