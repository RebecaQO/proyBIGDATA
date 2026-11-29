# Manual de Instalación y Despliegue (3 VMs)

## 1. Requisitos previos

- **3 máquinas virtuales Ubuntu Server 22.04 LTS** (recomendado: VM1 16 GB RAM / 4 vCPU, VM2 y VM3 8–12 GB RAM / 2–4 vCPU, 60+ GB disco).
- **Conectividad VPN entre las 3 VMs**:
  - Los scripts detectan automáticamente la interfaz que porta `RADMIN_CIDR` (por defecto `26.0.0.0/8`).
  - **Nota sobre Radmin VPN (D-02)**: el cliente oficial de Radmin VPN solo existe para Windows. Opciones recomendadas:
    1. Ejecutar Radmin VPN en el **host Windows** y conectar las VMs mediante adaptador puente / NAT enrutable, o bien
    2. Usar **ZeroTier**, **Tailscale** o **WireGuard** directamente en Ubuntu Server, ajustando `RADMIN_CIDR`, `VM1_IP`, `VM2_IP`, `VM3_IP` y `SELF_IP` en `.env`.
- Acceso SSH y privilegios `sudo` en cada VM.

## 2. Copiar cada carpeta a su VM

- `vm1/` → `/opt/judicial-bigdata/` en **VM1**
- `vm2/` → `/opt/judicial-bigdata/` en **VM2**
- `vm3/` → `/opt/judicial-bigdata/` en **VM3**

## 3. Paso a paso de despliegue

### Fase 1: Preparación base (en VM1, VM2 y VM3)
```bash
cd /opt/judicial-bigdata
./scripts/install-docker.sh        # Instala Docker Engine + Compose + wait-vpn.conf
# Cerrar sesión y volver a entrar si el usuario fue agregado al grupo docker
cp .env.example .env
nano .env                          # Configurar SELF_IP, VM1_IP, VM2_IP, VM3_IP y contraseñas
./scripts/check-network.sh         # Verifica interfaz VPN y conectividad
./scripts/configure-firewall.sh    # Configura UFW + DOCKER-USER
./scripts/build-images.sh          # Construye judicial/hadoop-spark:1.0 (y superset en VM1)
```

### Fase 2: Cluster ID de Kafka y configuración (VM1 → VM2/VM3)
```bash
# En VM1:
./scripts/gen-cluster-id.sh        # Genera KAFKA_CLUSTER_ID y lo guarda en .env
```
Copiar el valor de `KAFKA_CLUSTER_ID` al archivo `.env` de **VM2** y **VM3**.

Luego, en **VM1, VM2 y VM3**:
```bash
./scripts/render-config.sh         # Renderiza plantillas *.tmpl con envsubst
./scripts/init-dirs.sh             # Crea bind mounts con UID/GID correctos
```

### Fase 3: Descarga de JARs y arranque de `core`
```bash
# En VM1:
./scripts/download-jars.sh         # Descarga JARs (Hive + Spark S3/Iceberg/Kafka)
./scripts/start.sh core            # Levanta Kafka 1, MinIO, Postgres, NN, DN1, RM, NM1
```
```bash
# En VM2 y VM3:
./scripts/join-cluster.sh core && ./scripts/start.sh core
```

### Fase 4: Verificación `core` e inicialización (VM1)
```bash
# Verificar quórum Kafka (3 voters), 3 DataNodes Live y 3 NodeManagers RUNNING
./scripts/init-hdfs.sh
./scripts/publish-spark-jars.sh
./scripts/init-minio-buckets.sh
./scripts/create-kafka-topics.sh
```

### Fase 5: Arranque de `serving` y `tools`
```bash
# En VM1:
./scripts/start.sh serving         # Hive Metastore, Trino Coordinator, Superset
```
```bash
# En VM2 y VM3:
./scripts/join-cluster.sh serving && ./scripts/start.sh serving
```
```bash
# En VM1:
./scripts/init-iceberg-namespaces.sh
./scripts/superset-add-databases.sh
./scripts/verify-services.sh
```

### Fase 6: Ejecución del pipeline y evidencias (VM1)
```bash
docker compose --profile tools up -d spark-client
docker compose --profile tools exec -T spark-client \
  spark-submit --master yarn --deploy-mode client /opt/apps/smoke_yarn.py
./scripts/yarn-evidence.sh
./scripts/run_pipeline.sh
./scripts/run-queries.sh
./scripts/collect-evidence.sh
```
