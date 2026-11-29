# VM2 — Nodo de Almacenamiento, Procesamiento y Eventos

Esta carpeta es autocontenida y se despliega en `/opt/judicial-bigdata/` de **VM2**.

## Servicios incluidos
- **core**: `kafka` (Broker 2 KRaft), `datanode`, `nodemanager`.
- **serving**: `trino-worker` (`trino-worker-2`).

## Inicio rápido
```bash
cp .env.example .env
# Copiar KAFKA_CLUSTER_ID desde VM1 y completar MINIO_ROOT_USER / MINIO_ROOT_PASSWORD
./scripts/render-config.sh
./scripts/init-dirs.sh
./scripts/build-images.sh
./scripts/join-cluster.sh core && ./scripts/start.sh core
```
