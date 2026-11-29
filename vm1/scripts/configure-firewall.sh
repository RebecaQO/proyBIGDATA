#!/usr/bin/env bash
set -euo pipefail

uso() {
  cat <<'EOF'
Uso: ./scripts/configure-firewall.sh [--help]

Configura UFW (SSH + tráfico desde RADMIN_CIDR permitido, resto denegado) y reglas
en la cadena DOCKER-USER para proteger puertos bridge sin desactivar iptables de Docker.
EOF
}

if [[ "${1:-}" == "--help" || "${1:-}" == "-h" ]]; then
  uso
  exit 0
fi

RAIZ="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
ENV_FILE="$RAIZ/.env"
[[ -f "$ENV_FILE" ]] || { echo "ERROR: Falta $ENV_FILE" >&2; exit 1; }
# shellcheck disable=SC1090
source "$ENV_FILE"

RADMIN_CIDR="${RADMIN_CIDR:-26.0.0.0/8}"

echo "Configurando UFW para permitir SSH y todo el tráfico desde ${RADMIN_CIDR}..."
sudo ufw --force reset
sudo ufw default deny incoming
sudo ufw default allow outgoing
sudo ufw allow 22/tcp comment 'SSH'
sudo ufw allow from "${RADMIN_CIDR}" comment 'Red VPN BigData'
sudo ufw --force enable

echo "Configurando reglas en DOCKER-USER para puertos publicados..."
# Limpiar reglas previas marcadas si existen y aplicar regla limpia
sudo iptables -N DOCKER-USER 2>/dev/null || true
sudo iptables -F DOCKER-USER
sudo iptables -A DOCKER-USER -m conntrack --ctstate ESTABLISHED,RELATED -j RETURN
sudo iptables -A DOCKER-USER -s 127.0.0.0/8 -j RETURN
sudo iptables -A DOCKER-USER -s 172.16.0.0/12 -j RETURN
sudo iptables -A DOCKER-USER -s "${RADMIN_CIDR}" -j RETURN
sudo iptables -A DOCKER-USER -p tcp -m multiport --dports 5432,8080,8088,9000,9001,9083,9092,9093 -j DROP
sudo iptables -A DOCKER-USER -j RETURN

# Persistencia de DOCKER-USER al reiniciar mediante servicio systemd simple
cat <<EOF | sudo tee /etc/systemd/system/docker-user-firewall.service >/dev/null
[Unit]
Description=Reglas DOCKER-USER para Plataforma Big Data Judicial
After=docker.service
Requires=docker.service

[Service]
Type=oneshot
RemainAfterExit=yes
ExecStart=/bin/bash -c 'iptables -F DOCKER-USER && iptables -A DOCKER-USER -m conntrack --ctstate ESTABLISHED,RELATED -j RETURN && iptables -A DOCKER-USER -s 127.0.0.0/8 -j RETURN && iptables -A DOCKER-USER -s 172.16.0.0/12 -j RETURN && iptables -A DOCKER-USER -s ${RADMIN_CIDR} -j RETURN && iptables -A DOCKER-USER -p tcp -m multiport --dports 5432,8080,8088,9000,9001,9083,9092,9093 -j DROP && iptables -A DOCKER-USER -j RETURN'

[Install]
WantedBy=multi-user.target
EOF

sudo systemctl daemon-reload
sudo systemctl enable docker-user-firewall.service
echo "Firewall configurado correctamente."
