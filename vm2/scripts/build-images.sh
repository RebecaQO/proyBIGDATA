#!/usr/bin/env bash
set -euo pipefail

uso() {
  cat <<'EOF'
Uso: ./scripts/build-images.sh [--help]

Construye la imagen local judicial/hadoop-spark:1.0 y, si existe docker/superset/Dockerfile
en esta VM, construye también judicial/superset:1.0.
EOF
}

if [[ "${1:-}" == "--help" || "${1:-}" == "-h" ]]; then
  uso
  exit 0
fi

RAIZ="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

echo "Construyendo judicial/hadoop-spark:1.0..."
docker build -t judicial/hadoop-spark:1.0 "$RAIZ/docker/hadoop-spark"

if [[ -f "$RAIZ/docker/superset/Dockerfile" ]]; then
  echo "Construyendo judicial/superset:1.0..."
  docker build -t judicial/superset:1.0 "$RAIZ/docker/superset"
fi

echo "Imágenes construidas correctamente."
