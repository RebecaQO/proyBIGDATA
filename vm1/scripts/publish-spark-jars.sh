#!/usr/bin/env bash
set -euo pipefail

uso() {
  cat <<'EOF'
Uso: ./scripts/publish-spark-jars.sh [--help]

Sube a hdfs:///spark/jars/ los JARs base de $SPARK_HOME/jars más los JARs
extra descargados en ./jars/spark/ desde el contenedor spark-client.
EOF
}

if [[ "${1:-}" == "--help" || "${1:-}" == "-h" ]]; then
  uso
  exit 0
fi

RAIZ="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$RAIZ"

docker compose --profile tools up -d spark-client

echo "Publicando JARs de Spark y conectores en hdfs:///spark/jars/..."
docker compose --profile tools exec -T spark-client bash -c "
  hdfs dfs -mkdir -p /spark/jars &&
  hdfs dfs -put -f /opt/spark/jars/*.jar /spark/jars/ &&
  hdfs dfs -put -f /opt/jars/spark/*.jar /spark/jars/ &&
  echo 'Total JARs en HDFS:' &&
  hdfs dfs -ls /spark/jars | wc -l
"
echo "JARs publicados en HDFS correctamente."
