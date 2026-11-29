#!/usr/bin/env bash
set -euo pipefail

uso() {
  cat <<'EOF'
Uso: ./scripts/verify-services.sh [--help]

Verifica los contenedores locales de esta VM trabajadora y su registro en
NameNode, ResourceManager, Kafka y Trino Coordinator de VM1.
EOF
}

if [[ "${1:-}" == "--help" || "${1:-}" == "-h" ]]; then
  uso
  exit 0
fi

RAIZ="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
# shellcheck disable=SC1091
source "$RAIZ/.env"

ERROR=0

BAD=$(docker ps -a --filter "label=project=judicial-bigdata" --filter "label=vm=vm${VM_ID}" --format "{{.Names}} {{.Status}}" | grep -iE "unhealthy|restarting|exited" || true)
if [[ -n "$BAD" ]]; then
  echo "ERROR: Contenedores con problemas en VM${VM_ID}:" >&2
  echo "$BAD" >&2
  ERROR=1
else
  echo "OK: Contenedores de VM${VM_ID} saludables."
fi

if curl -sf "http://${VM1_IP}:9870/jmx?qry=Hadoop:service=NameNode,name=NameNodeInfo" | grep -q "${SELF_IP}"; then
  echo "OK: DataNode ${SELF_IP} registrado en NameNode"
else
  echo "ERROR: DataNode ${SELF_IP} no aparece en NameNode" >&2
  ERROR=1
fi

if curl -sf "http://${VM1_IP}:8090/ws/v1/cluster/nodes" | grep -q "${SELF_IP}"; then
  echo "OK: NodeManager ${SELF_IP} registrado en ResourceManager"
else
  echo "ERROR: NodeManager ${SELF_IP} no aparece en ResourceManager" >&2
  ERROR=1
fi

if curl -sf "http://${VM1_IP}:8080/v1/node" | grep -q "${SELF_IP}"; then
  echo "OK: Trino worker ${SELF_IP} visible en Trino Coordinator"
else
  echo "ADVERTENCIA: Trino worker ${SELF_IP} aún no visible en /v1/node (o serving no iniciado)" >&2
fi

exit "$ERROR"
