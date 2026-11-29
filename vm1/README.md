# VM1 — Nodo Coordinador, Data Lake y Analítica

Esta carpeta es autocontenida y se despliega en `/opt/judicial-bigdata/` de **VM1**.

## Servicios incluidos
- **core**: `kafka` (Broker 1 KRaft), `minio`, `postgres`, `namenode`, `datanode`, `resourcemanager`, `nodemanager`.
- **serving**: `hive-metastore`, `trino-coordinator`, `superset`.
- **tools**: `spark-client` (driver Spark sobre YARN y ejecución de scripts Python).
- **extras** (apagado por defecto): `kafka-ui`.

## Inicio rápido
```bash
cp .env.example .env
# Editar .env con IPs y credenciales reales
./scripts/gen-cluster-id.sh
./scripts/render-config.sh
./scripts/init-dirs.sh
./scripts/download-jars.sh
./scripts/start.sh core
```
Ver [../docs/MANUAL_INSTALACION.md](../docs/MANUAL_INSTALACION.md) para la secuencia completa junto con VM2 y VM3.
