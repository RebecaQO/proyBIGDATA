#!/usr/bin/env bash
set -euo pipefail

uso() {
  cat <<'EOF'
Uso: ./scripts/collect-evidence.sh [--help]

Recolecta evidencias reales del clúster en ../evidencias/:
- Quórum Kafka KRaft y listado de tópicos
- Reporte HDFS (3 DataNodes Live)
- Reporte YARN (3 NodeManagers RUNNING)
- Nodos Trino y catálogos
- Conteos y DESCRIBE de tablas Iceberg Silver y Gold
- Listado de objetos en MinIO (bronze, silver, gold)
EOF
}

if [[ "${1:-}" == "--help" || "${1:-}" == "-h" ]]; then
  uso
  exit 0
fi

RAIZ="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
EVID_DIR="$(cd "$RAIZ/.." && pwd)/evidencias"
mkdir -p "$EVID_DIR"
cd "$RAIZ"
# shellcheck disable=SC1091
source "$RAIZ/.env"

echo "Recolectando evidencias en $EVID_DIR..."

docker compose exec -T kafka /opt/kafka/bin/kafka-metadata-quorum.sh \
  --bootstrap-server "${VM1_IP}:9092" describe --status > "$EVID_DIR/kafka_quorum.txt" 2>&1 || true

docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server "${VM1_IP}:9092" --describe > "$EVID_DIR/kafka_topics.txt" 2>&1 || true

docker compose --profile tools exec -T spark-client hdfs dfsadmin -report > "$EVID_DIR/hdfs_report.txt" 2>&1 || true
docker compose --profile tools exec -T spark-client yarn node -list > "$EVID_DIR/yarn_nodes.txt" 2>&1 || true

docker compose exec -T trino-coordinator trino --execute "
  SELECT node_id, http_uri, state, coordinator FROM system.runtime.nodes;
  SHOW CATALOGS;
  SHOW TABLES IN iceberg.silver;
  SHOW TABLES IN iceberg.gold;
" > "$EVID_DIR/trino_cluster_y_tablas.txt" 2>&1 || true

docker compose exec -T trino-coordinator trino --execute "
  SELECT 'silver.causas' AS tabla, count(*) AS filas FROM iceberg.silver.causas
  UNION ALL SELECT 'silver.actuaciones', count(*) FROM iceberg.silver.actuaciones
  UNION ALL SELECT 'silver.resoluciones', count(*) FROM iceberg.silver.resoluciones
  UNION ALL SELECT 'silver.audiencias', count(*) FROM iceberg.silver.audiencias
  UNION ALL SELECT 'silver.eventos_validados', count(*) FROM iceberg.silver.eventos_validados
  UNION ALL SELECT 'gold.carga_por_juzgado', count(*) FROM iceberg.gold.carga_por_juzgado
  UNION ALL SELECT 'gold.tiempos_procesales', count(*) FROM iceberg.gold.tiempos_procesales
  UNION ALL SELECT 'gold.tendencia_mensual_causas', count(*) FROM iceberg.gold.tendencia_mensual_causas
  UNION ALL SELECT 'gold.audiencias_y_suspensiones', count(*) FROM iceberg.gold.audiencias_y_suspensiones
  UNION ALL SELECT 'gold.top_juzgados_retardacion', count(*) FROM iceberg.gold.top_juzgados_retardacion
  UNION ALL SELECT 'gold.indicadores_ventana', count(*) FROM iceberg.gold.indicadores_ventana;
" > "$EVID_DIR/conteos_iceberg.txt" 2>&1 || true

docker compose exec -T trino-coordinator trino --execute "
  DESCRIBE iceberg.silver.causas;
  SELECT * FROM iceberg.gold.\"carga_por_juzgado\$snapshots\";
  SELECT * FROM iceberg.gold.carga_por_juzgado LIMIT 10;
" > "$EVID_DIR/iceberg_describe.txt" 2>&1 || true

docker compose --profile tools exec -T spark-client python3 - <<'PY' > "$EVID_DIR/minio_buckets.txt" 2>&1 || true
import os, boto3
s3 = boto3.client(
    "s3",
    endpoint_url=f"http://{os.environ['VM1_IP']}:9000",
    aws_access_key_id=os.environ["MINIO_ROOT_USER"],
    aws_secret_access_key=os.environ["MINIO_ROOT_PASSWORD"],
)
for bucket in ["bronze", "silver", "gold", "warehouse"]:
    resp = s3.list_objects_v2(Bucket=bucket, MaxKeys=20)
    print(f"=== Bucket: {bucket} (muestra hasta 20 objetos) ===")
    for obj in resp.get("Contents", []):
        print(f"  {obj['Key']} ({obj['Size']} bytes)")
PY

echo "Evidencias recolectadas en $EVID_DIR"
