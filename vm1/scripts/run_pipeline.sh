#!/usr/bin/env bash
set -euo pipefail

uso() {
  cat <<'EOF'
Uso: ./scripts/run_pipeline.sh [--total N] [--help]

Ejecuta el pipeline completo E2E sobre el clúster:
1. verify-services.sh
2. generar_fuentes.py -> HDFS /landing -> ingesta_archivos_bronze.py (YARN)
3. streaming_kafka.py en background (YARN)
4. generador_eventos.py + productor_kafka.py (>=100.000 eventos) + consumidor_kafka.py
5. Sondeo hasta confirmar datos en Bronze y parada limpia del streaming
6. silver_etl.py -> gold_datasets.py -> analisis_sparksql.py
7. Resumen de tiempos y conteos por capa en ../evidencias/pipeline_resumen.txt
EOF
}

TOTAL_EVENTOS=100000
while [[ $# -gt 0 ]]; do
  case "$1" in
    --help|-h) uso; exit 0 ;;
    --total) TOTAL_EVENTOS="$2"; shift 2 ;;
    *) echo "Opción desconocida: $1" >&2; uso; exit 1 ;;
  esac
done

RAIZ="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
EVID_DIR="$(cd "$RAIZ/.." && pwd)/evidencias"
mkdir -p "$EVID_DIR"
cd "$RAIZ"
# shellcheck disable=SC1091
source "$RAIZ/.env"

RESUMEN="$EVID_DIR/pipeline_resumen.txt"
: > "$RESUMEN"
log_etapa() {
  echo "[$(date -Iseconds)] $1" | tee -a "$RESUMEN"
}

T0=$(date +%s)
log_etapa "1. Verificando servicios en VM1..."
./scripts/verify-services.sh

docker compose --profile tools up -d spark-client

T1=$(date +%s)
log_etapa "2. Generando fuentes CSV/JSON y cargando Bronze batch (YARN)..."
docker compose --profile tools exec -T spark-client python3 /opt/apps/generar_fuentes.py --out-dir /opt/data
docker compose --profile tools exec -T spark-client bash -c "
  hdfs dfs -put -f /opt/data/catalogo_juzgados.csv /landing/csv/ &&
  hdfs dfs -put -f /opt/data/poblacion_distrito.csv /landing/csv/ &&
  hdfs dfs -put -f /opt/data/causas_historicas.jsonl /landing/json/
"
docker compose --profile tools exec -T spark-client spark-submit --master yarn --deploy-mode client /opt/apps/ingesta_archivos_bronze.py
log_etapa "   Duración etapa 2: $(( $(date +%s) - T1 ))s"

T2=$(date +%s)
log_etapa "3. Iniciando streaming_kafka.py en YARN..."
docker compose --profile tools exec -T spark-client bash -c "
  nohup spark-submit --master yarn --deploy-mode client \
    --conf spark.executor.instances=2 \
    /opt/apps/streaming_kafka.py > /opt/evidencias/streaming_kafka.log 2>&1 &
  echo \$! > /tmp/streaming_kafka.pid
"

log_etapa "4. Generando y publicando ${TOTAL_EVENTOS} eventos + consumidor DLQ en paralelo..."
docker compose --profile tools exec -T spark-client bash -c "
  python3 /opt/apps/consumidor_kafka.py --max-messages ${TOTAL_EVENTOS} > /opt/evidencias/consumidor_kafka.log 2>&1 &
  CONS_PID=\$!
  python3 /opt/apps/productor_kafka.py --total ${TOTAL_EVENTOS} --batch-size 500 --sleep 0.01 --seed 42 | tee /opt/evidencias/productor_kafka.log
  wait \$CONS_PID || true
"
log_etapa "   Duración etapa 3+4: $(( $(date +%s) - T2 ))s"

log_etapa "5. Sondeando Bronze en MinIO antes de detener streaming..."
docker compose --profile tools exec -T spark-client python3 - <<'PY'
import os, time, boto3
s3 = boto3.client(
    "s3",
    endpoint_url=f"http://{os.environ['VM1_IP']}:9000",
    aws_access_key_id=os.environ["MINIO_ROOT_USER"],
    aws_secret_access_key=os.environ["MINIO_ROOT_PASSWORD"],
)
for intento in range(36):
    resp = s3.list_objects_v2(Bucket="bronze", Prefix="eventos_judiciales/", MaxKeys=5)
    if resp.get("KeyCount", 0) > 0:
        print(f"Datos detectados en s3a://bronze/eventos_judiciales/ (intento {intento+1})")
        break
    time.sleep(5)
else:
    raise SystemExit("ERROR: Timeout esperando datos en Bronze.")
PY

docker compose --profile tools exec -T spark-client bash -c "
  if [[ -f /tmp/streaming_kafka.pid ]]; then
    kill -TERM \$(cat /tmp/streaming_kafka.pid) 2>/dev/null || true
    sleep 5
  fi
"

T3=$(date +%s)
log_etapa "6. Ejecutando silver_etl.py, gold_datasets.py y analisis_sparksql.py sobre YARN..."
docker compose --profile tools exec -T spark-client spark-submit --master yarn --deploy-mode client --conf spark.executor.instances=2 /opt/apps/silver_etl.py --mode full
docker compose --profile tools exec -T spark-client spark-submit --master yarn --deploy-mode client --conf spark.executor.instances=2 /opt/apps/gold_datasets.py
docker compose --profile tools exec -T spark-client spark-submit --master yarn --deploy-mode client --conf spark.executor.instances=2 /opt/apps/analisis_sparksql.py
log_etapa "   Duración etapa 6: $(( $(date +%s) - T3 ))s"

log_etapa "7. Conteos finales Silver/Gold en Trino:"
docker compose exec -T trino-coordinator trino --execute "
  SELECT 'silver.causas' AS tabla, count(*) AS filas FROM iceberg.silver.causas
  UNION ALL SELECT 'silver.eventos_validados', count(*) FROM iceberg.silver.eventos_validados
  UNION ALL SELECT 'gold.carga_por_juzgado', count(*) FROM iceberg.gold.carga_por_juzgado
  UNION ALL SELECT 'gold.tiempos_procesales', count(*) FROM iceberg.gold.tiempos_procesales
  UNION ALL SELECT 'gold.tendencia_mensual_causas', count(*) FROM iceberg.gold.tendencia_mensual_causas
  UNION ALL SELECT 'gold.audiencias_y_suspensiones', count(*) FROM iceberg.gold.audiencias_y_suspensiones
  UNION ALL SELECT 'gold.top_juzgados_retardacion', count(*) FROM iceberg.gold.top_juzgados_retardacion;
" | tee -a "$RESUMEN"

log_etapa "Pipeline E2E finalizado en $(( $(date +%s) - T0 ))s."
