#!/usr/bin/env bash
set -euo pipefail

uso() {
  cat <<'EOF'
Uso: ./scripts/check-network.sh [--help] [--ports]

Verifica la interfaz y dirección IP dentro de RADMIN_CIDR, realiza ping a VM1, VM2 y VM3,
y con --ports comprueba puertos críticos mediante nc -z.
EOF
}

CHECK_PORTS=0
while [[ $# -gt 0 ]]; do
  case "$1" in
    --help|-h) uso; exit 0 ;;
    --ports) CHECK_PORTS=1; shift ;;
    *) echo "Opción desconocida: $1" >&2; uso; exit 1 ;;
  esac
done

RAIZ="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
ENV_FILE="$RAIZ/.env"
[[ -f "$ENV_FILE" ]] || { echo "ERROR: Falta $ENV_FILE (copia .env.example a .env)." >&2; exit 1; }
# shellcheck disable=SC1090
source "$ENV_FILE"

RADMIN_CIDR="${RADMIN_CIDR:-26.0.0.0/8}"
IFACE_INFO=$(python3 - "$RADMIN_CIDR" <<'PY'
import ipaddress, subprocess, sys
net = ipaddress.ip_network(sys.argv[1], strict=False)
out = subprocess.check_output(["ip", "-4", "-o", "addr", "show"], text=True)
for line in out.splitlines():
    parts = line.split()
    iface = parts[1]
    addr = parts[3].split("/")[0]
    if ipaddress.ip_address(addr) in net:
        print(f"{iface} {addr}")
        sys.exit(0)
sys.exit(1)
PY
) || {
  echo "ERROR: No se detectó ninguna interfaz con IP en ${RADMIN_CIDR}." >&2
  exit 1
}

echo "Interfaz VPN detectada: ${IFACE_INFO}"
DETECTED_IP="${IFACE_INFO#* }"
if [[ "$DETECTED_IP" != "${SELF_IP}" ]]; then
  echo "ADVERTENCIA: La IP detectada (${DETECTED_IP}) difiere de SELF_IP (${SELF_IP}) en .env" >&2
fi

for ip in "$VM1_IP" "$VM2_IP" "$VM3_IP"; do
  if ping -c 2 -W 2 "$ip" >/dev/null 2>&1; then
    echo "OK: Ping a $ip exitoso"
  else
    echo "ADVERTENCIA: Sin respuesta ping desde $ip" >&2
  fi
done

if [[ "$CHECK_PORTS" -eq 1 ]]; then
  for target in "${VM1_IP}:9092" "${VM1_IP}:8020" "${VM1_IP}:8090" "${VM1_IP}:9000" "${VM1_IP}:9083" "${VM1_IP}:8080" \
                "${VM2_IP}:9092" "${VM3_IP}:9092"; do
    host="${target%:*}"
    port="${target#*:}"
    if nc -z -w 2 "$host" "$port" >/dev/null 2>&1; then
      echo "OK: Puerto $target abierto"
    else
      echo "INFO: Puerto $target no responde aún"
    fi
  done
fi
