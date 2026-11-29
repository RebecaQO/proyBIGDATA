#!/usr/bin/env bash
set -euo pipefail

uso() {
  cat <<'EOF'
Uso: ./scripts/benchmark.sh [muestras] [intervalo_seg] [--help]

Muestrea docker stats en esta VM y guarda un CSV en ../evidencias/docker_stats_vmN.csv.
Por defecto: 12 muestras cada 5 segundos (1 minuto).
EOF
}

if [[ "${1:-}" == "--help" || "${1:-}" == "-h" ]]; then
  uso
  exit 0
fi

MUESTRAS="${1:-12}"
INTERVALO="${2:-5}"
RAIZ="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
EVID_DIR="$(cd "$RAIZ/.." && pwd)/evidencias"
mkdir -p "$EVID_DIR"

VM_ID="1"
if [[ -f "$RAIZ/.env" ]]; then
  # shellcheck disable=SC1091
  source "$RAIZ/.env"
fi

OUT_CSV="$EVID_DIR/docker_stats_vm${VM_ID}.csv"
echo "timestamp,container,cpu_perc,mem_usage,mem_perc,net_io,block_io" > "$OUT_CSV"

echo "Capturando $MUESTRAS muestras cada ${INTERVALO}s en $OUT_CSV..."
for ((i=1; i<=MUESTRAS; i++)); do
  TS="$(date -Iseconds)"
  docker stats --no-stream --format "${TS},{{.Name}},{{.CPUPerc}},{{.MemUsage}},{{.MemPerc}},{{.NetIO}},{{.BlockIO}}" >> "$OUT_CSV"
  if (( i < MUESTRAS )); then
    sleep "$INTERVALO"
  fi
done

echo "Benchmark finalizado: $OUT_CSV"
