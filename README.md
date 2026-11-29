# Plataforma Big Data Judicial Boliviano (3 VMs)

Plataforma distribuida de ingeniería de datos y analítica para el dominio del **Sistema Judicial Boliviano** (datos 100 % sintéticos inspirados en SIREJ y estadísticas públicas del Órgano Judicial de Bolivia), desplegada sobre **3 máquinas virtuales Ubuntu Server** con Docker Engine y Docker Compose.

## Arquitectura general

| VM | Rol | Servicios |
|---|---|---|
| **VM1** | Coordinación, Data Lake, catálogo y analítica | HDFS NameNode · HDFS DataNode · YARN ResourceManager · YARN NodeManager · Kafka Broker 1 · MinIO · PostgreSQL · Hive Metastore · Trino Coordinator · Apache Superset · `spark-client` (profile `tools`) |
| **VM2** | Almacenamiento, procesamiento y eventos | HDFS DataNode · YARN NodeManager · Kafka Broker 2 · Trino Worker |
| **VM3** | Almacenamiento, procesamiento y eventos | HDFS DataNode · YARN NodeManager · Kafka Broker 3 · Trino Worker |

- **Almacenamiento**: HDFS (`/landing`, staging YARN, JARs de Spark) + MinIO (capas **Bronze**, **Silver**, **Gold** y `warehouse`).
- **Formato de tablas**: Apache Iceberg (`iceberg.silver.*` e `iceberg.gold.*`) sobre Parquet + Snappy, con catálogo en Hive Metastore (PostgreSQL).
- **Procesamiento**: Apache Spark 3.5.3 ejecutándose **sobre YARN** (`--master yarn --deploy-mode client`).
- **Ingesta en tiempo real**: Clúster Kafka de 3 nodos en modo KRaft + productores/consumidores Python + Spark Structured Streaming.
- **Consulta y visualización**: Trino distribuido (1 coordinator + 2 workers) conectado a Apache Superset.

## Estructura del repositorio

```text
.
├── AGENTES.md              # Especificación técnica del proyecto
├── CHANGELOG.md            # Versiones fijas verificadas de imágenes y JARs
├── sync-common.sh          # Sincroniza scripts comunes y Dockerfile hadoop-spark entre vm1/vm2/vm3
├── check-ports.sh          # Verifica que no existan puertos duplicados en los docker-compose.yml
├── docs/                   # Arquitectura, decisiones, manual, pruebas y defensa
├── evidencias/             # Salidas capturadas en ejecución por collect-evidence.sh
├── vm1/                    # Carpeta autocontenida para VM1 (/opt/judicial-bigdata/)
├── vm2/                    # Carpeta autocontenida para VM2 (/opt/judicial-bigdata/)
└── vm3/                    # Carpeta autocontenida para VM3 (/opt/judicial-bigdata/)
```

## Orden rápido de despliegue

1. Preparar cada VM (Docker, red VPN, firewall e imagen `judicial/hadoop-spark:1.0`):
   ```bash
   ./scripts/install-docker.sh
   ./scripts/check-network.sh
   ./scripts/configure-firewall.sh
   ./scripts/build-images.sh
   ```
2. En **VM1**, generar el `KAFKA_CLUSTER_ID` y copiarlo al `.env` de las 3 VMs:
   ```bash
   ./scripts/gen-cluster-id.sh
   ```
3. Configurar `.env` (partiendo de `.env.example`), renderizar plantillas e inicializar directorios en las 3 VMs:
   ```bash
   cp .env.example .env
   ./scripts/render-config.sh
   ./scripts/init-dirs.sh
   ```
4. En **VM1**, descargar JARs externos y levantar el perfil `core`:
   ```bash
   ./scripts/download-jars.sh
   ./scripts/start.sh core
   ```
5. En **VM2** y **VM3**, esperar a VM1 y levantar `core`:
   ```bash
   ./scripts/join-cluster.sh core && ./scripts/start.sh core
   ```
6. En **VM1**, inicializar HDFS, publicar JARs de Spark en HDFS, crear buckets MinIO y tópicos Kafka:
   ```bash
   ./scripts/init-hdfs.sh
   ./scripts/publish-spark-jars.sh
   ./scripts/init-minio-buckets.sh
   ./scripts/create-kafka-topics.sh
   ```
7. Levantar el perfil `serving` en VM1 y luego en VM2/VM3:
   ```bash
   # VM1
   ./scripts/start.sh serving
   # VM2 y VM3
   ./scripts/join-cluster.sh serving && ./scripts/start.sh serving
   ```
8. En **VM1**, inicializar esquemas Iceberg, registrar Trino en Superset y ejecutar el pipeline:
   ```bash
   ./scripts/init-iceberg-namespaces.sh
   ./scripts/superset-add-databases.sh
   ./scripts/run_pipeline.sh
   ./scripts/run-queries.sh
   ./scripts/collect-evidence.sh
   ```

Para instrucciones detalladas, consulte [docs/MANUAL_INSTALACION.md](docs/MANUAL_INSTALACION.md) y [docs/ARQUITECTURA.md](docs/ARQUITECTURA.md).
