#!/usr/bin/env bash
set -euo pipefail

uso() {
  cat <<'EOF'
Uso: ./scripts/download-jars.sh [--help]

Descarga desde Maven Central los JARs necesarios para Hive Metastore (PostgreSQL + S3A)
y para Spark sobre YARN (S3A, Iceberg, Kafka Structured Streaming), verificando sus
checksums SHA-1. Idempotente.
EOF
}

if [[ "${1:-}" == "--help" || "${1:-}" == "-h" ]]; then
  uso
  exit 0
fi

RAIZ="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
HIVE_DIR="$RAIZ/jars/hive"
SPARK_DIR="$RAIZ/jars/spark"
mkdir -p "$HIVE_DIR" "$SPARK_DIR"

MAVEN_BASE="https://repo1.maven.org/maven2"

descargar_jar() {
  local grupo_path="$1"
  local artefacto="$2"
  local version="$3"
  local destino_dir="$4"
  local jar="${artefacto}-${version}.jar"
  local url="${MAVEN_BASE}/${grupo_path}/${artefacto}/${version}/${jar}"
  local destino="${destino_dir}/${jar}"
  local sha_esperado=""

  if [[ -f "$destino" ]]; then
    echo "OK (ya existe): $jar"
    return 0
  fi

  echo "Descargando $jar..."
  curl -fsSL "$url" -o "$destino"
  sha_esperado=$(curl -fsSL "${url}.sha1" | tr -d '[:space:]')
  echo "${sha_esperado}  ${destino}" | sha1sum -c -
}

# JARs para Hive Metastore
descargar_jar "org/postgresql" "postgresql" "42.7.7" "$HIVE_DIR"
descargar_jar "org/apache/hadoop" "hadoop-aws" "3.3.4" "$HIVE_DIR"
descargar_jar "com/amazonaws" "aws-java-sdk-bundle" "1.12.262" "$HIVE_DIR"

# JARs para Spark sobre YARN (S3A, Iceberg, Kafka)
descargar_jar "org/apache/hadoop" "hadoop-aws" "3.3.4" "$SPARK_DIR"
descargar_jar "com/amazonaws" "aws-java-sdk-bundle" "1.12.262" "$SPARK_DIR"
descargar_jar "org/apache/iceberg" "iceberg-spark-runtime-3.5_2.12" "1.6.1" "$SPARK_DIR"
descargar_jar "org/apache/spark" "spark-sql-kafka-0-10_2.12" "3.5.3" "$SPARK_DIR"
descargar_jar "org/apache/spark" "spark-token-provider-kafka-0-10_2.12" "3.5.3" "$SPARK_DIR"
descargar_jar "org/apache/kafka" "kafka-clients" "3.4.1" "$SPARK_DIR"
descargar_jar "org/apache/commons" "commons-pool2" "1.11.1" "$SPARK_DIR"

echo "Todos los JARs fueron descargados y verificados."
