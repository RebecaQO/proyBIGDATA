#!/usr/bin/env bash
set -euo pipefail

uso() {
  cat <<'EOF'
Uso: ./scripts/install-docker.sh [--help]

Instala Docker Engine y Docker Compose plugin desde el repositorio oficial de Docker
para Ubuntu 22.04, agrega el usuario actual al grupo docker y configura el drop-in
systemd wait-vpn.conf para esperar hasta 120s una IP dentro de RADMIN_CIDR.
EOF
}

if [[ "${1:-}" == "--help" || "${1:-}" == "-h" ]]; then
  uso
  exit 0
fi

RAIZ="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
RADMIN_CIDR="26.0.0.0/8"
if [[ -f "$RAIZ/.env" ]]; then
  # shellcheck disable=SC1091
  source "$RAIZ/.env"
  RADMIN_CIDR="${RADMIN_CIDR:-26.0.0.0/8}"
fi

if ! command -v docker >/dev/null 2>&1; then
  echo "Instalando Docker Engine y Docker Compose plugin..."
  sudo apt-get update
  sudo apt-get install -y ca-certificates curl gnupg lsb-release gettext-base netcat-openbsd ufw python3
  sudo install -m 0755 -d /etc/apt/keyrings
  if [[ ! -f /etc/apt/keyrings/docker.asc ]]; then
    curl -fsSL https://download.docker.com/linux/ubuntu/gpg | sudo tee /etc/apt/keyrings/docker.asc >/dev/null
    sudo chmod a+r /etc/apt/keyrings/docker.asc
  fi
  ARCH="$(dpkg --print-architecture)"
  CODENAME="$(. /etc/os-release && echo "${VERSION_CODENAME}")"
  echo "deb [arch=${ARCH} signed-by=/etc/apt/keyrings/docker.asc] https://download.docker.com/linux/ubuntu ${CODENAME} stable" \
    | sudo tee /etc/apt/sources.list.d/docker.list >/dev/null
  sudo apt-get update
  sudo apt-get install -y docker-ce docker-ce-cli containerd.io docker-buildx-plugin docker-compose-plugin
else
  echo "Docker ya está instalado: $(docker --version)"
  sudo apt-get update -qq
  sudo apt-get install -y -qq gettext-base netcat-openbsd ufw python3
fi

TARGET_USER="${SUDO_USER:-$USER}"
if ! id -nG "$TARGET_USER" | grep -qw docker; then
  sudo usermod -aG docker "$TARGET_USER"
  echo "Usuario '$TARGET_USER' agregado al grupo docker (vuelve a iniciar sesión para aplicarlo)."
fi

echo "Configurando drop-in systemd /etc/systemd/system/docker.service.d/wait-vpn.conf..."
sudo mkdir -p /etc/systemd/system/docker.service.d
cat <<EOF | sudo tee /etc/systemd/system/docker.service.d/wait-vpn.conf >/dev/null
[Service]
ExecStartPre=/bin/bash -c 'CIDR="${RADMIN_CIDR}"; PREFIX="\${CIDR%%.*}"; for i in \$(seq 1 60); do ip -4 -o addr show | grep -qE "inet \${PREFIX}\." && exit 0; sleep 2; done; echo "ADVERTENCIA: No se detectó IP VPN en \${CIDR} tras 120s" >&2; exit 0'
EOF

sudo systemctl daemon-reload
sudo systemctl enable docker
sudo systemctl start docker
echo "Instalación de Docker completada."
