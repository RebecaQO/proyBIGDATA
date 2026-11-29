#!/usr/bin/env bash
set -euo pipefail

uso() {
  cat <<'EOF'
Uso: ./sync-common.sh [--help]

Copia los scripts comunes y el Dockerfile de hadoop-spark desde vm1/ hacia vm2/ y vm3/
para mantener las tres carpetas autocontenidas sincronizadas.
EOF
}

if [[ "${1:-}" == "--help" || "${1:-}" == "-h" ]]; then
  uso
  exit 0
fi

RAIZ="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

SCRIPTS_COMUNES=(
  "install-docker.sh"
  "configure-firewall.sh"
  "check-network.sh"
  "render-config.sh"
  "init-dirs.sh"
  "build-images.sh"
  "wait-for.sh"
  "start.sh"
  "stop.sh"
  "destroy-data.sh"
)

for vm in vm2 vm3; do
  mkdir -p "$RAIZ/$vm/scripts" "$RAIZ/$vm/docker/hadoop-spark"
  for s in "${SCRIPTS_COMUNES[@]}"; do
    if [[ -f "$RAIZ/vm1/scripts/$s" ]]; then
      cp -f "$RAIZ/vm1/scripts/$s" "$RAIZ/$vm/scripts/$s"
      chmod +x "$RAIZ/$vm/scripts/$s"
    else
      echo "ADVERTENCIA: No se encontró vm1/scripts/$s" >&2
    fi
  done
  if [[ -f "$RAIZ/vm1/docker/hadoop-spark/Dockerfile" ]]; then
    cp -f "$RAIZ/vm1/docker/hadoop-spark/Dockerfile" "$RAIZ/$vm/docker/hadoop-spark/Dockerfile"
  fi
  if [[ -f "$RAIZ/vm1/docker/hadoop-spark/entrypoint.sh" ]]; then
    cp -f "$RAIZ/vm1/docker/hadoop-spark/entrypoint.sh" "$RAIZ/$vm/docker/hadoop-spark/entrypoint.sh"
    chmod +x "$RAIZ/$vm/docker/hadoop-spark/entrypoint.sh"
  fi
  echo "Sincronizado hacia $vm/"
done

echo "Sincronización completada."
