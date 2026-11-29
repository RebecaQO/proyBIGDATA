#!/usr/bin/env bash
set -euo pipefail

uso() {
  cat <<'EOF'
Uso: ./scripts/init-minio-buckets.sh [--help]

Crea los buckets obligatorios en MinIO (bronze, silver, gold, warehouse) usando
el cliente mc en contenedor temporal (con fallback boto3 en spark-client). Idempotente.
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

BUCKETS=(bronze silver gold warehouse)

if docker run --rm --network host --entrypoint /bin/sh minio/mc:RELEASE.2024-11-17T19-35-25Z -c "
  mc alias set local http://${VM1_IP}:9000 '${MINIO_ROOT_USER}' '${MINIO_ROOT_PASSWORD}' &&
  for b in ${BUCKETS[*]}; do mc mb --ignore-existing local/\$b; done &&
  mc ls local
"; then
  echo "Buckets creados con mc."
else
  echo "Usando fallback boto3 en spark-client..."
  docker compose --profile tools up -d spark-client
  docker compose --profile tools exec -T spark-client python3 - <<'PY'
import os, boto3
s3 = boto3.client(
    "s3",
    endpoint_url=f"http://{os.environ['VM1_IP']}:9000",
    aws_access_key_id=os.environ["MINIO_ROOT_USER"],
    aws_secret_access_key=os.environ["MINIO_ROOT_PASSWORD"],
)
existentes = {b["Name"] for b in s3.list_buckets().get("Buckets", [])}
for b in ["bronze", "silver", "gold", "warehouse"]:
    if b not in existentes:
        s3.create_bucket(Bucket=b)
        print(f"Bucket creado: {b}")
    else:
        print(f"Bucket ya existe: {b}")
PY
fi
