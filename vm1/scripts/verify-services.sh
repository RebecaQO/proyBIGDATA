#!/usr/bin/env bash
set -euo pipefail

uso() {
  cat <<'EOF'
Uso: ./scripts/verify-services.sh [--help]

Verifica el estado de todos los servicios de VM1 (contenedores saludables,
NameNode :9870, ResourceManager :8090, MinIO :9001, Kafka --list, Hive :9083,
Trino SHOW CATALOGS y Superset /health). Sale con código != 0 si algo falla.
EOF
}

if [[ "${1:-}" == "--help" || "${1:-}" == "-h" ]]; then
  uso
  exit 0
fi

RAIZ="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$RAIZ"
# shellcheck disable=SC1091
source "$RAIZ/.env"

ERROR=0

echo "=== Verificando contenedores en VM1 ==="
BAD=$(docker ps -a --filter "label=project=judicial-bigdata" --filter "label=vm=vm1" --format "{{.Names}} {{.Status}}" | grep -iE "unhealthy|restarting|exited" || true)
if [[ -n "$BAD" ]]; then
  echo "ERROR: Contenedores con problemas:" >&2
  echo "$BAD" >&2
  ERROR=1
else
  echo "OK: Todos los contenedores activos están saludables."
fi

check_http() {
  local nombre="$1"
  local url="$2"
  if curl -sf --max-time 5 "$url" >/dev/null; then
    echo "OK: $nombre ($url)"
  else
    echo "ERROR: $nombre no responde en $url" >&2
    ERROR=1
  fi
}

check_http "NameNode UI" "http://${VM1_IP}:9870/jmx"
check_http "YARN ResourceManager UI" "http://${VM1_IP}:8090/ws/v1/cluster/info"
check_http "MinIO S3" "http://${VM1_IP}:9000/minio/health/live"
check_http "Superset" "http://${VM1_IP}:8088/health"

if nc -z -w 3 "${VM1_IP}" 9083 >/dev/null 2>&1; then
  echo "OK: Hive Metastore TCP 9083"
else
  echo "ERROR: Hive Metastore TCP 9083 no responde" >&2
  ERROR=1
fi

if docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server "${VM1_IP}:9092" --list >/dev/null 2>&1; then
  echo "OK: Kafka --list responde"
else
  echo "ERROR: Kafka --list falló" >&2
  ERROR=1
fi

if docker compose exec -T trino-coordinator trino --execute "SHOW CATALOGS;" 2>/dev/null | grep -q "iceberg"; then
  echo "OK: Trino catálogo iceberg disponible"
else
  echo "ERROR: Trino no responde o falta catálogo iceberg" >&2
  ERROR=1
fi

exit "$ERROR"
