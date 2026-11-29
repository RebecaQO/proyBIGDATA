#!/usr/bin/env bash
set -euo pipefail

uso() {
  cat <<'EOF'
Uso: ./scripts/render-config.sh [--help]

Renderiza todas las plantillas config/**/*.tmpl usando envsubst con una lista
blanca de variables de entorno cargadas desde .env.
EOF
}

if [[ "${1:-}" == "--help" || "${1:-}" == "-h" ]]; then
  uso
  exit 0
fi

RAIZ="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
ENV_FILE="$RAIZ/.env"
[[ -f "$ENV_FILE" ]] || { echo "ERROR: Falta $ENV_FILE (copia .env.example a .env)." >&2; exit 1; }

set -a
# shellcheck disable=SC1090
source "$ENV_FILE"
set +a

VARS_PERMITIDAS='${VM_ID} ${NODE_ID} ${SELF_IP} ${VM1_IP} ${VM2_IP} ${VM3_IP} ${RADMIN_CIDR} ${KAFKA_CLUSTER_ID} ${KAFKA_HEAP} ${MINIO_ROOT_USER} ${MINIO_ROOT_PASSWORD} ${POSTGRES_USER} ${POSTGRES_PASSWORD} ${POSTGRES_DB} ${SUPERSET_DB} ${HDFS_CLUSTER_NAME} ${HDFS_REPLICATION} ${YARN_NM_MEMORY_MB} ${YARN_NM_VCORES} ${YARN_MAX_ALLOC_MB} ${SPARK_EXECUTOR_INSTANCES} ${SPARK_EXECUTOR_MEMORY} ${SPARK_EXECUTOR_CORES} ${SPARK_DRIVER_MEMORY}'

COUNT=0
while IFS= read -r -d '' tmpl; do
  destino="${tmpl%.tmpl}"
  envsubst "$VARS_PERMITIDAS" < "$tmpl" > "$destino"
  case "$(basename "$destino")" in
    hive-site.xml|iceberg.properties|hive.properties|spark-defaults.conf)
      chmod 600 "$destino"
      ;;
    *)
      chmod 644 "$destino"
      ;;
  esac
  echo "Renderizado: ${destino#"$RAIZ"/}"
  COUNT=$((COUNT + 1))
done < <(find "$RAIZ/config" -type f -name '*.tmpl' -print0)

echo "Total de plantillas renderizadas: $COUNT"
