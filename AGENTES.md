# AGENTS.md — Plataforma Big Data Judicial Boliviano (3 VMs)

> Instrucciones para agentes de IA (Antigravity, Claude Code, Codex, etc.) y para el equipo humano.
> **Objetivo:** generar en un único repositorio TODOS los archivos necesarios para ejecutar el proyecto: tres carpetas `vm1/`, `vm2/` y `vm3/` autocontenidas (compose, configuración, scripts, imágenes), más la aplicación de datos (en `vm1/`) y la documentación/entregables del enunciado.
> **Fuente de verdad de la arquitectura:** el documento *“Proyecto de BigData”* (enunciado). Este archivo lo implementa; **si algo de aquí contradice al enunciado, gana el enunciado.**

---

## 0. Cómo debe trabajar el agente

1. Lee este documento completo antes de escribir cualquier archivo.
2. **No agregues, quites ni sustituyas componentes** respecto a la sección 1. Lo que no está en el enunciado queda fuera (ver 1.3).
3. Genera en el orden de la sección 13 y valida cada fase antes de seguir.
4. Nunca declares “verificado” algo que no ejecutaste. Separa en el informe final: *validado localmente* (sintaxis, `docker compose config`) vs. *pendiente de validar en las VMs*.
5. Si dudas de un tag de imagen o versión de JAR, **no lo inventes**: verifica en Docker Hub / Maven Central y regístralo en `CHANGELOG.md`.
6. Nunca inventes mediciones, capturas ni resultados de pruebas: los documentos de evidencia llevan plantillas y los datos los produce `collect-evidence.sh` al ejecutarse en las VMs.
7. Si algo no está especificado, elige la opción más simple y robusta y anótala en `docs/DECISIONES.md`.

### Reglas de calidad (obligatorias)

- Nada de `latest`: imágenes con tag fijo.
- Cero credenciales en archivos versionados: todo en `.env` (gitignored) + `.env.example` con placeholders.
- Bash: `#!/usr/bin/env bash`, `set -euo pipefail`, idempotente, con `--help`, mensajes en español, pasa `shellcheck`.
- Python 3.10, type hints, `argparse`, `logging`; pasa `python -m py_compile`.
- Todo servicio: `restart: unless-stopped`, `container_name`, `healthcheck`, `mem_limit` parametrizado y labels `project=judicial-bigdata`, `vm=vmN`.
- Documentación, comentarios y mensajes en **español**.

---

## 1. Arquitectura obligatoria (según el enunciado)

### 1.1 Componentes por máquina

| VM | Rol | Componentes (exactamente estos) |
|---|---|---|
| **VM1** | Coordinación, Data Lake principal, catálogo, recepción de eventos y servicios analíticos | HDFS **NameNode** · HDFS **DataNode** · YARN **ResourceManager** · YARN **NodeManager** · **Kafka Broker 1** · **MinIO** · **PostgreSQL** · **Hive Metastore** · **Trino Coordinator** · **Apache Superset** |
| **VM2** | Almacenamiento, procesamiento y eventos | HDFS **DataNode** · YARN **NodeManager** · **Kafka Broker 2** · **Trino Worker** |
| **VM3** | Almacenamiento, procesamiento y eventos | HDFS **DataNode** · YARN **NodeManager** · **Kafka Broker 3** · **Trino Worker** |

Además: **Spark** (ETL, Structured Streaming, Spark SQL, tablas Iceberg) se ejecuta **sobre YARN**; el *driver* corre en un contenedor cliente en VM1 (no es un servicio permanente). **Apache Iceberg** es el formato de tablas (catálogo Hive Metastore, datos en MinIO).

### 1.2 Requisitos del enunciado que condicionan el diseño

- 3 VMs Ubuntu Server, red que comunique los nodos, **Docker Engine + Docker Compose**.
- Kafka: **3 brokers KRaft**; productores y **consumidores** en Python; JSON; **≥ 100.000 eventos sintéticos**; consumo con **Spark Structured Streaming** que contemple *recepción, validación, transformación, duplicados y cálculo de indicadores con ventanas temporales*; resultados integrados al Data Lake.
- Medallion: **Bronze** (CSV, JSON y eventos Kafka, con fuente/estructura/organización documentadas) → **Silver** (limpieza, validación, duplicados, nulos, tipos, **JOIN entre fuentes**, Parquet+Snappy gestionado por Iceberg) → **Gold** (**≥ 5 datasets** analíticos) y demostración de la progresión entre capas.
- Spark: ETL, transformación, Parquet, Iceberg, **Spark SQL**, tiempo real, y **al menos una aplicación ejecutada sobre YARN, documentada**.
- Trino ↔ Hive Metastore + MinIO + Iceberg; **≥ 10 consultas** analíticas (JOIN, CTE, agregaciones, subconsultas, ventanas, análisis temporal).
- Superset conectado a **Trino**; **≥ 4 dashboards** con descripción de propósito y datos usados.

### 1.3 Fuera de alcance (NO incluir)

Spark standalone (master/workers), Apache Doris, Kafka Connect, Airflow, Spark History Server y cualquier otro servicio no listado en 1.1. **Excepción opcional:** `kafka-ui` bajo el profile `extras` (apagado por defecto, no entra en las pruebas ni en la rúbrica).

### 1.4 Dominio

**Sistema judicial boliviano**: causas, actuaciones, audiencias, resoluciones, tiempos procesales y carga de trabajo (inspirado en SIREJ y estadísticas públicas del Órgano Judicial de Bolivia). Los datos son **100 % sintéticos**.

### 1.5 Trazabilidad con la rúbrica (100 pts)

| Criterio | Pts | Dónde se demuestra |
|---|---|---|
| Infraestructura distribuida y Hadoop | 20 | `vm1/`,`vm2/`,`vm3/` · 3 DataNodes live · 3 NodeManagers · replicación 3 · app Spark en YARN · `docs/SPARK_YARN.md` |
| Data Lake, Medallion, Iceberg y Parquet | 20 | Buckets `bronze/silver/gold` · tablas `iceberg.silver.*` y `iceberg.gold.*` · `docs/BRONZE_FUENTES.md` · evidencias por capa |
| Kafka, Spark y tiempo real | 20 | 3 brokers KRaft · `generador_eventos.py`, `productor_kafka.py`, `consumidor_kafka.py` · `streaming_kafka.py` |
| Consultas SQL y Trino | 15 | `queries/analiticas.sql` (10) · resultados capturados |
| Dashboards Superset | 10 | `superset/dashboards.md` (4, con propósito y datos) |
| Documentación, pruebas y defensa | 15 | `docs/*` · `evidencias/` · `docs/INFORME_PRUEBAS.md` · `docs/DEFENSA.md` |

---

## 2. Decisiones técnicas (resuelven problemas de prompts anteriores)

| ID | Decisión obligatoria | Motivo |
|---|---|---|
| D-01 | Cada VM tiene su red bridge local `bigdata`. La comunicación **entre VMs** usa siempre las IPs de la VPN (`VM1_IP`, `VM2_IP`, `VM3_IP`). | Una red Docker bridge no cruza hosts. |
| D-02 | No asumir que existe una interfaz `radmin` en Ubuntu: el cliente oficial de Radmin VPN es solo Windows. Las IPs van en `.env`; `check-network.sh` detecta la interfaz que porta `RADMIN_CIDR` (por defecto `26.0.0.0/8`). La doc indica alternativas (Radmin en el host Windows con red puente, ZeroTier, Tailscale, WireGuard) cambiando solo `.env`. | Evitar un despliegue que no arranca. |
| D-03 | **Spark corre sobre YARN** (`--master yarn`, modo client). El enunciado lo exige. | Requisito explícito. |
| D-04 | **Imagen propia `judicial/hadoop-spark:1.0`** (Dockerfile en `docker/hadoop-spark/`): base `eclipse-temurin:11-jre-jammy` + Hadoop **3.3.6** + Spark **3.5.3-bin-hadoop3** + Python 3.10 + libs pip. Se usa para NameNode, DataNode, ResourceManager, NodeManager y `spark-client`. | Las imágenes `bde2020` (Java 8/Debian antiguo) no traen Python moderno y los executors PySpark fallarían. Misma imagen = mismo Java y Python en driver y executors. |
| D-05 | Servicios **Hadoop con `network_mode: host`** (NN, DN, RM, NM) y `spark-client` también `host`. Las direcciones se fijan a `SELF_IP` en los XML. | Los executors corren dentro de los NodeManagers y deben ser alcanzables entre VMs (shuffle, block manager). Con bridge anunciarían IPs de contenedor inalcanzables. |
| D-06 | Puertos reasignados para evitar colisiones: NameNode RPC **8020** (no 9000: lo usa MinIO), YARN RM UI **8090** (8088 es de Superset). | Colisiones del diseño previo. |
| D-07 | `KAFKA_CLUSTER_ID` = UUID base64 de 22 caracteres generado con `kafka-storage.sh random-uuid`, **idéntico en las 3 VMs**. | `judicial-kraft-cluster` no es válido. |
| D-08 | **Prohibido** `"iptables": false` en `daemon.json` (rompe NAT/puertos de Docker). Control de acceso: puertos bridge enlazados a la IP VPN + reglas en `DOCKER-USER`; servicios `host` protegidos con UFW permitiendo **todo el tráfico desde `RADMIN_CIDR`** (YARN/Spark usan puertos efímeros) y denegando el resto. | Seguridad sin romper Docker. |
| D-09 | `install-docker.sh` crea el drop-in `docker.service.d/wait-vpn.conf` (espera ≤120 s a una IP en `RADMIN_CIDR`). | Los puertos enlazados a la IP VPN fallan si Docker arranca antes que la interfaz. |
| D-10 | Bronze conserva datos **crudos** (JSON/CSV) en MinIO. No es tabla Iceberg. Para consultarlo desde Trino se expone opcionalmente con el catálogo `hive` (tabla externa `hive.bronze.*`). | `iceberg.bronze.eventos-judiciales` era inválido. |
| D-11 | Silver y Gold son **tablas Iceberg del catálogo** `iceberg` (namespaces `silver`, `gold`) con `LOCATION` en `s3a://silver/` y `s3a://gold/`; `write.parquet.compression-codec=snappy`. | Cumple “Parquet+Snappy gestionado por Iceberg”. |
| D-12 | HDFS tiene un rol real: **zona de aterrizaje** de archivos CSV/JSON (`/landing`), *staging* de YARN, y JARs de Spark (`/spark/jars`). Bronze/Silver/Gold viven en MinIO. | El enunciado incluye HDFS; debe usarse con sentido. |
| D-13 | Trino con tag fijo (≥ 470, verificar). Superset con metadata en **PostgreSQL** y credenciales desde `.env`. | Reproducibilidad y seguridad. |
| D-14 | Persistencia con *bind mounts* `./<servicio>/…` (convención del YAML de referencia del equipo). `init-dirs.sh` los crea con UID/GID correctos; todos gitignored. | Coherencia con el trabajo previo. |
| D-15 | En los eventos, `timestamp` = **tiempo de emisión** (≈ ahora, con jitter de segundos); `fecha_ingreso` y `fecha_resolucion` son fechas **de negocio** históricas (≤ `timestamp`). | Con timestamps históricos, watermark y ventanas de Structured Streaming descartarían todo. |

---

## 3. Red e identidad

| VM | Hostname | IP VPN (ejemplo) |
|---|---|---|
| VM1 | `vm1-master` | `26.10.10.11` |
| VM2 | `vm2-worker` | `26.10.10.12` |
| VM3 | `vm3-worker` | `26.10.10.13` |

- Las IPs reales se leen **siempre** de `.env`. No hardcodear IPs en compose, configs ni scripts.
- Configs con IPs/credenciales se generan desde plantillas `*.tmpl` con `scripts/render-config.sh` (`envsubst` con lista blanca de variables). Los renderizados van a `.gitignore`; `chmod 600` si tienen secretos.
- `check-network.sh`: detecta interfaz/IP en `RADMIN_CIDR`, ping a las otras VMs y `nc -z` a puertos críticos.

---

## 4. Mapa de puertos

Servicios en bridge: puertos publicados enlazados a `${SELF_IP}`. Servicios `host`: escuchan en `${SELF_IP}` (configurado en XML).

### VM1
| Servicio | Modo | Puertos |
|---|---|---|
| Kafka 1 | bridge | 9092 (clientes), 9093 (controller) |
| MinIO | bridge | 9000 (S3), 9001 (consola) |
| PostgreSQL | bridge | 5432 solo `127.0.0.1` + red `bigdata` |
| Hive Metastore | bridge | 9083 |
| NameNode | host | 8020 (RPC), 9870 (UI) |
| DataNode | host | 9864, 9866, 9867 |
| ResourceManager | host | 8032, 8030, 8031, 8033, **8090** (UI) |
| NodeManager | host | 45454 (RPC), 8040, 8042 (UI), 13562 (shuffle) |
| spark-client (driver) | host | 7078 (`driver.port`), 7079 (`blockManager`), 4040 (UI) |
| Trino coordinator | bridge | 8080 |
| Superset | bridge | 8088 |

### VM2 y VM3
| Servicio | Modo | Puertos |
|---|---|---|
| Kafka 2 / 3 | bridge | 9092, 9093 |
| DataNode | host | 9864, 9866, 9867 |
| NodeManager | host | 45454, 8040, 8042, 13562 |
| Trino worker | bridge | 8080 |

---

## 5. Estructura del repositorio

```
judicial-bigdata/
├── AGENTS.md
├── README.md                       # visión general + orden de despliegue
├── CHANGELOG.md                    # versiones finales de imágenes/JARs
├── .gitignore
├── sync-common.sh                  # copia scripts comunes a vm1/vm2/vm3
├── docs/
│   ├── ARQUITECTURA.md             # diagramas Mermaid: infraestructura, red/puertos, flujo Medallion
│   ├── DECISIONES.md
│   ├── BRONZE_FUENTES.md           # fuente, estructura y organización de cada dato Bronze
│   ├── SPARK_YARN.md               # cómo se ejecuta y verifica una app en YARN
│   ├── MANUAL_INSTALACION.md       # manual de instalación y despliegue paso a paso
│   ├── INFORME_PRUEBAS.md          # plantilla: pruebas, rendimiento y uso de recursos
│   ├── DEFENSA.md                  # guion de demo (10–15 min) + preguntas técnicas probables
│   └── TROUBLESHOOTING.md
├── evidencias/                     # salidas de collect-evidence.sh (gitkeep)
├── vm1/                            # → /opt/judicial-bigdata/ en VM1
│   ├── docker-compose.yml
│   ├── .env.example
│   ├── Makefile
│   ├── README.md
│   ├── docker/
│   │   ├── hadoop-spark/Dockerfile
│   │   └── superset/Dockerfile     # apache/superset:4.1.1 + trino[sqlalchemy] + psycopg2-binary
│   ├── config/
│   │   ├── hadoop/   core-site.xml.tmpl  hdfs-site.xml.tmpl  yarn-site.xml.tmpl  capacity-scheduler.xml
│   │   ├── hive/     hive-site.xml.tmpl
│   │   ├── trino-coordinator/ config.properties.tmpl node.properties.tmpl jvm.config
│   │   │                      catalog/iceberg.properties.tmpl  catalog/hive.properties.tmpl
│   │   ├── spark/    spark-defaults.conf.tmpl
│   │   ├── superset/ superset_config.py
│   │   └── postgres/ init-superset-db.sql
│   ├── scripts/
│   ├── apps/                       # solo VM1 (ver sección 9)
│   ├── data/                       # CSV/JSON fuente generados (gitignored salvo muestras)
│   ├── queries/analiticas.sql
│   └── superset/dashboards.md
├── vm2/
│   ├── docker-compose.yml  .env.example  Makefile  README.md
│   ├── docker/hadoop-spark/Dockerfile
│   ├── config/ hadoop/ (core-site, hdfs-site, yarn-site .tmpl) · trino-worker/ (config, node, jvm, catalog/*)
│   └── scripts/
└── vm3/                            # idéntica a vm2 con identificadores propios
```

`sync-common.sh` mantiene idénticos entre VMs: `install-docker.sh`, `configure-firewall.sh`, `check-network.sh`, `render-config.sh`, `init-dirs.sh`, `build-images.sh`, `wait-for.sh`, `start.sh`, `stop.sh` y el Dockerfile `hadoop-spark`. Cada `vmN/` debe funcionar sola.

---

## 6. Variables de entorno (`.env.example`)

Mismo conjunto en las 3 VMs; cambian `VM_ID`, `SELF_IP`, `NODE_ID`.

```dotenv
# --- Identidad ---
VM_ID=1                       # 1 | 2 | 3
NODE_ID=1                     # Kafka node id (= VM_ID)
SELF_IP=26.10.10.11
VM1_IP=26.10.10.11
VM2_IP=26.10.10.12
VM3_IP=26.10.10.13
RADMIN_CIDR=26.0.0.0/8

# --- Kafka ---
KAFKA_CLUSTER_ID=             # gen-cluster-id.sh (igual en las 3 VMs)
KAFKA_HEAP=-Xmx1g -Xms1g

# --- MinIO ---
MINIO_ROOT_USER=
MINIO_ROOT_PASSWORD=

# --- PostgreSQL / Hive ---
POSTGRES_USER=hive
POSTGRES_PASSWORD=
POSTGRES_DB=metastore
SUPERSET_DB=superset

# --- Superset ---
SUPERSET_SECRET_KEY=          # openssl rand -base64 42
SUPERSET_ADMIN_USER=admin
SUPERSET_ADMIN_PASSWORD=
SUPERSET_ADMIN_EMAIL=admin@localhost

# --- Hadoop / YARN ---
HDFS_CLUSTER_NAME=judicial-cluster
HDFS_REPLICATION=3
YARN_NM_MEMORY_MB=4096
YARN_NM_VCORES=2
YARN_MAX_ALLOC_MB=2048

# --- Spark (sobre YARN) ---
SPARK_EXECUTOR_INSTANCES=3
SPARK_EXECUTOR_MEMORY=1g
SPARK_EXECUTOR_CORES=1
SPARK_DRIVER_MEMORY=1g

# --- Límites de memoria por contenedor ---
MEM_KAFKA=1536m
MEM_MINIO=1g
MEM_POSTGRES=512m
MEM_HIVE=1536m
MEM_NAMENODE=1536m
MEM_DATANODE=1g
MEM_RM=1g
MEM_NM=5g
MEM_TRINO_COORD=3g
MEM_TRINO_WORKER=4g
MEM_SUPERSET=2g
MEM_SPARK_CLIENT=2g
```

---

## 7. Especificación de servicios

Profiles: `core` (no depende de otras VMs ya arriba), `serving` (necesita el core de las 3 VMs), `tools` (spark-client), `extras` (opcional, apagado).

### 7.1 VM1

| Servicio | Imagen | Profile | Detalles |
|---|---|---|---|
| `kafka` | `apache/kafka:4.1.1` | core | Ver 7.3 |
| `minio` | `pgsty/silo:RELEASE.2026-11-12T00-00-00Z` (la del YAML de referencia) | core | `server /data --console-address ":9001"`; healthcheck `curl -f localhost:9000/minio/health/live`; `./minio/data:/data` |
| `postgres` | `postgres:15` | core | BDs `metastore` y `superset` (init SQL); healthcheck `pg_isready` |
| `namenode` | `judicial/hadoop-spark:1.0` | core | Ver 7.4 |
| `datanode` | `judicial/hadoop-spark:1.0` | core | Ver 7.4 |
| `resourcemanager` | `judicial/hadoop-spark:1.0` | core | Ver 7.5 |
| `nodemanager` | `judicial/hadoop-spark:1.0` | core | Ver 7.5 |
| `hive-metastore` | `apache/hive:4.0.0` (verificar tag) | serving | `SERVICE_NAME=metastore`, `DB_DRIVER=postgres`; monta JARs (`postgresql`, `hadoop-aws`, `aws-java-sdk-bundle`) en `/opt/hive/lib` y `hive-site.xml` renderizado; `depends_on: postgres (healthy)` |
| `trino-coordinator` | `trinodb/trino:<≥470 fijo>` | serving | Ver 7.6 |
| `superset` | build `./docker/superset` | serving | Ver 7.7 |
| `spark-client` | `judicial/hadoop-spark:1.0` | tools | `host`, `sleep infinity`; monta `./apps`, `./data`, `./config/{hadoop,spark}`; es donde corren generador, productor, consumidor y todos los `spark-submit` |
| `kafka-ui` | `provectuslabs/kafka-ui:<tag>` | extras | Opcional |

Bind mounts: `./kafka/data`, `./minio/data`, `./postgres/data`, `./hdfs/namenode`, `./hdfs/datanode`, `./yarn/nm-local`, `./yarn/nm-logs`, `./superset/home`, `./trino/data`.

### 7.2 VM2 y VM3

| Servicio | Imagen | Profile | Detalles |
|---|---|---|---|
| `kafka` | `apache/kafka:4.1.1` | core | `NODE_ID` 2 / 3 |
| `datanode` | `judicial/hadoop-spark:1.0` | core | `host` |
| `nodemanager` | `judicial/hadoop-spark:1.0` | core | `host` |
| `trino-worker` | `trinodb/trino:<mismo tag>` | serving | `node.id=trino-worker-2/3` |

### 7.3 Kafka (3 brokers KRaft por la VPN)

```yaml
kafka:
  image: apache/kafka:4.1.1
  container_name: kafka
  restart: unless-stopped
  ports: ["${SELF_IP}:9092:9092", "${SELF_IP}:9093:9093"]
  environment:
    CLUSTER_ID: ${KAFKA_CLUSTER_ID}
    KAFKA_NODE_ID: ${NODE_ID}
    KAFKA_PROCESS_ROLES: broker,controller
    KAFKA_LISTENERS: PLAINTEXT://:9092,CONTROLLER://:9093
    KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://${SELF_IP}:9092
    KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT
    KAFKA_CONTROLLER_LISTENER_NAMES: CONTROLLER
    KAFKA_INTER_BROKER_LISTENER_NAME: PLAINTEXT
    KAFKA_CONTROLLER_QUORUM_VOTERS: 1@${VM1_IP}:9093,2@${VM2_IP}:9093,3@${VM3_IP}:9093
    KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 3
    KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR: 3
    KAFKA_TRANSACTION_STATE_LOG_MIN_ISR: 2
    KAFKA_DEFAULT_REPLICATION_FACTOR: 3
    KAFKA_MIN_INSYNC_REPLICAS: 2
    KAFKA_NUM_PARTITIONS: 3
    KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS: 0
    KAFKA_HEAP_OPTS: ${KAFKA_HEAP}
  volumes: ["./kafka/data:/var/lib/kafka/data"]
```

- Se necesita mayoría (2 de 3) para que el quórum funcione; documentarlo.
- Topics (idempotente): `eventos-judiciales` (3 particiones, RF=3) y `eventos-judiciales-dlq` (3, RF=3).
- Verificación: `kafka-metadata-quorum.sh --bootstrap-server ${VM1_IP}:9092 describe --status` → 3 voters.

### 7.4 HDFS (imagen propia, `host`)

El entrypoint de la imagen recibe el rol (`namenode|datanode|resourcemanager|nodemanager`) como `command`. Formatea el NameNode **solo si** `/data/namenode` está vacío (`-nonInteractive`). Corre como usuario `hadoop` (UID 1000).

`hdfs-site.xml.tmpl` (propiedades clave):
```
dfs.replication                                   ${HDFS_REPLICATION}
dfs.namenode.rpc-address                          ${VM1_IP}:8020
dfs.namenode.rpc-bind-host                        0.0.0.0
dfs.namenode.http-address                         ${VM1_IP}:9870
dfs.namenode.name.dir                             file:///data/namenode
dfs.datanode.data.dir                             file:///data/datanode
dfs.datanode.hostname                             ${SELF_IP}
dfs.client.use.datanode.hostname                  true
dfs.namenode.datanode.registration.ip-hostname-check  false
```
`core-site.xml.tmpl`: `fs.defaultFS=hdfs://${VM1_IP}:8020`.
Criterio: NameNode UI (`http://${VM1_IP}:9870`) → **3 DataNodes Live**; `hdfs dfsadmin -report` coincide.

### 7.5 YARN (imagen propia, `host`)

`yarn-site.xml.tmpl`:
```
yarn.resourcemanager.hostname                     ${VM1_IP}
yarn.resourcemanager.webapp.address               ${VM1_IP}:8090
yarn.nodemanager.hostname                         ${SELF_IP}
yarn.nodemanager.address                          ${SELF_IP}:45454
yarn.nodemanager.resource.memory-mb               ${YARN_NM_MEMORY_MB}
yarn.nodemanager.resource.cpu-vcores              ${YARN_NM_VCORES}
yarn.nodemanager.resource.detect-hardware-capabilities  false
yarn.scheduler.minimum-allocation-mb              256
yarn.scheduler.maximum-allocation-mb              ${YARN_MAX_ALLOC_MB}
yarn.nodemanager.vmem-check-enabled               false
yarn.nodemanager.aux-services                     mapreduce_shuffle
yarn.log-aggregation-enable                       true
yarn.nodemanager.local-dirs                       /data/nm-local
yarn.nodemanager.log-dirs                         /data/nm-logs
```
- `mem_limit` del NodeManager ≥ `YARN_NM_MEMORY_MB` + 1 GB (overhead del daemon).
- Criterio: RM UI (`http://${VM1_IP}:8090`) y `yarn node -list` → **3 NodeManagers RUNNING**.

### 7.6 Trino (1 coordinator + 2 workers)

- Coordinator (VM1): `coordinator=true`, `node-scheduler.include-coordinator=false`, `http-server.http.port=8080`, `discovery.uri=http://${VM1_IP}:8080`, `node.internal-address=${VM1_IP}`.
- Workers: `coordinator=false`, mismo `discovery.uri`, **`node.internal-address=${SELF_IP}`** (si no, se anuncian con IP de contenedor y el coordinator no los alcanza).
- `node.properties`: `node.environment=judicial`, `node.id=trino-coordinator | trino-worker-2 | trino-worker-3`, `node.data-dir=/data/trino`.
- `catalog/iceberg.properties` (S3 nativo):
```
connector.name=iceberg
iceberg.catalog.type=hive_metastore
hive.metastore.uri=thrift://${VM1_IP}:9083
iceberg.file-format=PARQUET
iceberg.compression-codec=SNAPPY
fs.native-s3.enabled=true
s3.endpoint=http://${VM1_IP}:9000
s3.region=us-east-1
s3.path-style-access=true
s3.aws-access-key=${MINIO_ROOT_USER}
s3.aws-secret-key=${MINIO_ROOT_PASSWORD}
```
- `catalog/hive.properties`: `connector.name=hive`, mismo metastore y `s3.*`, `hive.non-managed-table-writes-enabled=true`.
- Criterios: `SHOW CATALOGS` incluye `iceberg` y `hive`; `SELECT count(*) FROM system.runtime.nodes` = **3** (1 coordinator + 2 workers).

### 7.7 Superset

`docker/superset/Dockerfile`: base `apache/superset:4.1.1`, `USER root`, `pip install trino[sqlalchemy] psycopg2-binary`, volver a `USER superset`. `superset_config.py`: metadata en `postgresql+psycopg2://…/${SUPERSET_DB}`, `SECRET_KEY` desde entorno. Arranque: `superset db upgrade && superset fab create-admin (credenciales de .env) || true && superset init && /usr/bin/run-server.sh`.
Conexión registrada por `superset-add-databases.sh`: `trino://admin@${VM1_IP}:8080/iceberg/gold`.

### 7.8 Dependencias y healthchecks

- `hive-metastore` ← `postgres` (healthy) · `trino-*` ← `hive-metastore` + `minio` · `superset` ← `postgres` + `trino-coordinator`.
- Entre VMs no hay `depends_on`: `join-cluster.sh` usa `wait-for.sh host:port timeout` antes de `up`.
- Healthchecks: `interval 15s`, `timeout 10s`, `retries 10`, `start_period` ≥ 60 s para Hive, Trino y Hadoop.

---

## 8. Spark sobre YARN

### 8.1 Imagen y JARs
- `spark-client` y los NodeManagers usan la misma imagen (D-04). Los executors **no** necesitan Spark instalado en el NM: cargan los JARs desde HDFS.
- `scripts/publish-spark-jars.sh` (desde `spark-client`): sube a `hdfs:///spark/jars/` los JARs de `$SPARK_HOME/jars` **más** los extra descargados por `scripts/download-jars.sh` (Maven Central, con checksum; verificar versiones):

| JAR | Versión orientativa |
|---|---|
| `hadoop-aws` | 3.3.4 (debe coincidir con el Hadoop que trae Spark 3.5.3) |
| `aws-java-sdk-bundle` | 1.12.262 |
| `iceberg-spark-runtime-3.5_2.12` | 1.6.x |
| `spark-sql-kafka-0-10_2.12`, `spark-token-provider-kafka-0-10_2.12` | 3.5.3 |
| `kafka-clients`, `commons-pool2` | 3.4.1 / 1.11.1 |

  Para Hive Metastore se descargan además `postgresql` (JDBC 42.7.x), `hadoop-aws` y `aws-java-sdk-bundle` a `./jars/hive/`.
- `scripts/init-hdfs.sh`: crea `/landing/csv`, `/landing/json`, `/spark/jars`, `/user/hadoop`, `/tmp` con permisos adecuados.

### 8.2 `spark-defaults.conf.tmpl`
```
spark.master                              yarn
spark.submit.deployMode                   client
spark.yarn.jars                           hdfs://${VM1_IP}:8020/spark/jars/*.jar
spark.driver.host                         ${VM1_IP}
spark.driver.bindAddress                  0.0.0.0
spark.driver.port                         7078
spark.blockManager.port                   7079
spark.driver.memory                       ${SPARK_DRIVER_MEMORY}
spark.executor.instances                  ${SPARK_EXECUTOR_INSTANCES}
spark.executor.memory                     ${SPARK_EXECUTOR_MEMORY}
spark.executor.cores                      ${SPARK_EXECUTOR_CORES}
spark.executor.memoryOverhead             384m
spark.yarn.am.memory                      512m
spark.dynamicAllocation.enabled           false
spark.pyspark.python                      python3
spark.pyspark.driver.python               python3
spark.sql.extensions                      org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions
spark.sql.catalog.iceberg                 org.apache.iceberg.spark.SparkCatalog
spark.sql.catalog.iceberg.type            hive
spark.sql.catalog.iceberg.uri             thrift://${VM1_IP}:9083
spark.sql.catalog.iceberg.warehouse       s3a://warehouse/
spark.hadoop.fs.s3a.endpoint              http://${VM1_IP}:9000
spark.hadoop.fs.s3a.access.key            ${MINIO_ROOT_USER}
spark.hadoop.fs.s3a.secret.key            ${MINIO_ROOT_PASSWORD}
spark.hadoop.fs.s3a.path.style.access     true
spark.hadoop.fs.s3a.connection.ssl.enabled false
spark.hadoop.fs.s3a.impl                  org.apache.hadoop.fs.s3a.S3AFileSystem
spark.sql.parquet.compression.codec       snappy
spark.sql.shuffle.partitions              12
```
`HADOOP_CONF_DIR=/opt/hadoop/etc/hadoop` en `spark-client`, con los XML renderizados montados.

### 8.3 Dimensionamiento (capacidad total YARN = 3 × `YARN_NM_MEMORY_MB`)
- Streaming (`streaming_kafka.py`): 2 executors × 1 GB + AM 512 MB. Corre **mientras** se ejecutan generador/productor.
- Jobs batch (Silver/Gold/Spark SQL): se ejecutan con el streaming detenido o con ≤ 2 executors, para no dejar la cola sin recursos. Documentar en `docs/SPARK_YARN.md`.
- **Aplicación demostrativa en YARN** (`apps/smoke_yarn.py`): `spark-submit --master yarn` con una tarea que distribuya trabajo (p. ej. conteo + escritura S3A) y `scripts/yarn-evidence.sh` que captura `yarn application -list -appStates ALL`, `yarn application -status <id>`, `yarn logs -applicationId <id>` y la distribución de containers por nodo (los 3 NM deben aparecer).

---

## 9. Aplicación de datos (solo `vm1/apps/`, `queries/`, `superset/`, `data/`)

Todo corre dentro de `spark-client` (`docker compose --profile tools exec spark-client …`). `apps/requirements.txt`: `faker`, `confluent-kafka`, `boto3`.

### 9.1 Fuentes (cumple “CSV, JSON y Kafka” en Bronze)

| Fuente | Formato | Origen | Aterrizaje → Bronze |
|---|---|---|---|
| Eventos judiciales | JSON (Kafka `eventos-judiciales`) | `generador_eventos.py` + `productor_kafka.py` | `s3a://bronze/eventos_judiciales/` |
| Catálogo de juzgados | CSV | `generar_fuentes.py` | `hdfs:///landing/csv/` → `s3a://bronze/csv/catalogo_juzgados/` |
| Población por distrito (sintética, referencial) | CSV | `generar_fuentes.py` | `hdfs:///landing/csv/` → `s3a://bronze/csv/poblacion_distrito/` |
| Causas históricas | JSON Lines | `generar_fuentes.py` | `hdfs:///landing/json/` → `s3a://bronze/json/causas_historicas/` |

`apps/ingesta_archivos_bronze.py` (Spark **sobre YARN**) lee `/landing` (HDFS) y escribe en Bronze (MinIO), conservando datos crudos + `_ingest_ts` y `_source_file`. Los eventos referencian `juzgado_id` del catálogo para que el JOIN de Silver tenga sentido. Documentar en `docs/BRONZE_FUENTES.md`: fuente, esquema, organización (rutas/particiones), volumen y frecuencia.

### 9.2 `generador_eventos.py` y `generar_fuentes.py`
- Faker `es_ES` (fallback `es_MX`); `--seed` para reproducibilidad.
- Pool de causas con **múltiples eventos por causa** (Poisson λ=8, acotado 5–25; penales con más audiencias y pericias).
- Esquema del evento (v1): `evento_id`, `timestamp`, `tipo_evento` (`INGRESO_CAUSA|ACTUACION|RESOLUCION|AUDIENCIA`), `causa{id_causa, nro_expediente, materia, distrito_judicial, juzgado_id, juzgado, tipo_proceso, fecha_ingreso, fecha_resolucion (nullable), estado_actual}`, `actuacion{id_actuacion, tipo, descripcion, usuario_responsable, duracion_minutos}`, `audiencia{suspendida, motivo_suspension}`, `resolucion{tipo_resolucion, resultado, plazo_dias}`, `sujetos[{rol, tipo_persona, departamento}]`.
- Distribución: Santa Cruz 25 %, La Paz 22 %, Cochabamba 18 %, resto 35 %. Materias: Penal ~40 %, Civil ~25 %, Familia ~20 %, Social ~10 %, otras ~5 %. Estados: 60 % `EN_TRAMITE`, 25 % `RESUELTO`, 10 % `ARCHIVADO`, 5 % `EN_APELACION`.
- Plazos: penal 180–365 d, civil 90–180 d, **15 %** de causas > 730 d (retardación). `timestamp` según D-15.
- **Suciedad controlada (~1–2 %)**: `id_causa` nulo, `evento_id` duplicado, tipos inválidos, `materia` en minúsculas; el 100 % debe ser rastreable en las métricas de calidad.
- **≥ 100.000 eventos**.

### 9.3 `productor_kafka.py` y `consumidor_kafka.py` (Python, `confluent-kafka`)
- Productor: bootstrap `${VM1_IP}:9092,${VM2_IP}:9092,${VM3_IP}:9092`, clave = `id_causa`, `acks=all`, `enable.idempotence=true`; CLI `--total 100000 --batch-size 100 --sleep 0.1 --seed N`; resumen de enviados/fallidos.
- **Consumidor** (requisito explícito): grupo `grp-validador`; valida el JSON contra el esquema, cuenta por `tipo_evento`/distrito, publica inválidos en `eventos-judiciales-dlq`, imprime métricas (throughput, lag) y soporta `--max-messages`.

### 9.4 `streaming_kafka.py` — Structured Streaming (una sola app en YARN, 3 consultas)
1. **Bronze:** `readStream` Kafka → `from_json` con esquema explícito → JSON crudo a `s3a://bronze/eventos_judiciales/` particionado por columnas planas (`materia`, `anio`, `mes`, `dia`), + `raw_value` y metadatos Kafka (`partition`, `offset`, `kafka_timestamp`). Checkpoint `s3a://bronze/checkpoints/eventos_judiciales/`, `trigger(processingTime="30 seconds")`.
2. **Validación/transformación/duplicados:** reglas (id_causa no vacío, tipos, `fecha_ingreso <= timestamp`, normalización `upper()`), `withWatermark("timestamp","10 minutes")` + `dropDuplicates(["evento_id","timestamp"])`; válidos → `iceberg.silver.eventos_validados`; inválidos → `s3a://bronze/rechazados/` con motivo.
3. **Indicadores por ventana:** ventanas de 5 min (`window("timestamp","5 minutes")`) por `distrito`/`materia`: eventos, ingresos, resoluciones, audiencias, tasa de suspensión, duración promedio de actuaciones. Escritura con `foreachBatch` + `MERGE INTO` (modo `update`) en `iceberg.gold.indicadores_ventana`.
- Flag `--available-now` para ejecuciones finitas de prueba; parada limpia con SIGTERM.

### 9.5 `silver_etl.py` (batch, Spark sobre YARN)
- Lee Bronze (eventos + CSV + JSON históricos) y **hace JOIN** de eventos con `catalogo_juzgados` y `poblacion_distrito`; incorpora `causas_historicas` (unión con deduplicación por `id_causa`).
- Limpieza: `dropDuplicates(["evento_id"])`, nulos (descartar/imputar con regla documentada), conversión de tipos, `upper()`, `tiempo_tramite_dias = datediff(fecha_resolucion, fecha_ingreso)`.
- Tablas Iceberg (`iceberg.silver`): `causas` (1 fila por `id_causa`, estado más reciente por `row_number()`), `actuaciones` (FK `id_causa`), `resoluciones`, `audiencias`, `eventos_validados` (la alimenta el streaming).
- Propiedades: `write.parquet.compression-codec=snappy`; `--mode full|incremental` (`createOrReplace` / `MERGE`). Métricas de calidad (leídos, descartados por regla) en log y `s3a://silver/_quality/`.

### 9.6 `gold_datasets.py` — 5 tablas Iceberg obligatorias + 1 de streaming (`iceberg.gold`)
Particionadas por `periodo` (`YYYY-MM`) o `distrito`. `tasa_resolucion` es **fracción 0–1** en todas.

| # | Tabla | Esquema mínimo |
|---|---|---|
| 1 | `carga_por_juzgado` | distrito, materia, juzgado, total_causas_ingresadas, total_causas_resueltas, total_en_tramite, tasa_resolucion, causas_por_100k_hab, periodo |
| 2 | `tiempos_procesales` | materia, distrito, tipo_proceso, avg_plazo_dias, median_plazo_dias, p90_plazo_dias, total_resoluciones, periodo |
| 3 | `tendencia_mensual_causas` | periodo, materia, distrito, causas_ingresadas, causas_resueltas, causas_pendientes, variacion_mom |
| 4 | `audiencias_y_suspensiones` | distrito, materia, total_audiencias, audiencias_suspendidas, tasa_suspension, motivo_principal |
| 5 | `top_juzgados_retardacion` | distrito, juzgado, materia, total_causas_antiguas (>365 d), promedio_dias_retraso, ranking |
| + | `indicadores_ventana` (streaming) | ventana_inicio, ventana_fin, distrito, materia, eventos, ingresos, resoluciones, audiencias, tasa_suspension, duracion_prom_actuacion |

### 9.7 `analisis_sparksql.py`
Mínimo 3 análisis en **Spark SQL** (`spark.sql(...)`) sobre Silver/Gold (p. ej. top materias por tiempo de trámite, comparación Silver vs. Gold, calidad de datos), con salida impresa y guardada en `evidencias/`.

### 9.8 `queries/analiticas.sql` — 10 consultas Trino (comentadas: propósito, tablas, técnica)

| # | Técnica | Contenido |
|---|---|---|
| 1 | JOIN | Tasa de resolución + plazo promedio por distrito/materia |
| 2 | CTE + `ROW_NUMBER()` | Ranking de juzgados con mayor retardación |
| 3 | `GROUP BY … HAVING` | Distritos con tasa de resolución < 0.4 |
| 4 | Subconsulta escalar | Juzgados con plazo sobre el promedio nacional |
| 5 | `LAG()` | Variación mensual de ingresos por materia |
| 6 | `RANK()` | Top 5 juzgados por carga en cada distrito |
| 7 | Análisis temporal | Comparativa Q1–Q4 con `CASE WHEN` |
| 8 | JOIN múltiple | Suspensión de audiencias vs. plazo promedio por materia |
| 9 | Subconsulta correlacionada | Juzgados con más causas antiguas que el promedio de su distrito |
| 10 | Percentiles | `approx_percentile(plazo_dias, ARRAY[0.5,0.9,0.99])` por materia |

Cada una debe ejecutarse sin error y devolver filas. `scripts/run-queries.sh` las corre con `trino --server` y guarda resultados en `evidencias/`.

### 9.9 `superset/dashboards.md` — 4 dashboards (cada uno con **propósito**, **datos usados**, SQL base, métricas, filtros, tipo de gráfico)
1. **Carga Procesal Nacional** (`carga_por_juzgado`): heatmap distrito×materia, barras apiladas, KPIs.
2. **Tiempos de Justicia** (`tiempos_procesales`): box plot, tendencia, alerta > 365 d.
3. **Tendencia y Estacionalidad** (`tendencia_mensual_causas`): series de tiempo, ingresos vs. resoluciones, MoM.
4. **Alerta de Retardación** (`top_juzgados_retardacion`): top 20, ranking, semáforo por distrito. (Opcional: panel de tiempo real con `indicadores_ventana`.)

### 9.10 `run_pipeline.sh` (E2E)
1. `verify-services.sh` (Kafka, MinIO, HDFS, YARN, Hive, Trino).
2. `generar_fuentes.py` → subir a `hdfs:///landing` → `ingesta_archivos_bronze.py` (YARN).
3. Lanzar `streaming_kafka.py` en background (YARN, PID guardado).
4. Generar + publicar ≥ 100.000 eventos; lanzar `consumidor_kafka.py` en paralelo para demostrar el consumo.
5. Esperar con sondeo (no `sleep` ciego) a que Bronze tenga datos; detener streaming limpiamente.
6. `silver_etl.py` → `gold_datasets.py` → `analisis_sparksql.py`.
7. Conteos por capa (Bronze con Spark/`hive.bronze.*`; Silver y Gold con Trino) y resumen de tiempos por etapa → `evidencias/`.

---

## 10. Scripts por VM (`vmN/scripts/`)

| Script | VM | Función |
|---|---|---|
| `install-docker.sh` | todas | Docker Engine + Compose plugin (repo oficial, Ubuntu 22.04), grupo `docker`, drop-in `wait-vpn.conf`. Idempotente |
| `check-network.sh` | todas | Interfaz/IP en `RADMIN_CIDR`, ping a las otras VMs, `nc -z` |
| `configure-firewall.sh` | todas | UFW (SSH + todo desde `RADMIN_CIDR`, resto denegado) + `DOCKER-USER` para puertos bridge; persistente; **sin tocar `daemon.json`** |
| `build-images.sh` | todas | Construye `judicial/hadoop-spark:1.0` (y `superset` en VM1) |
| `gen-cluster-id.sh` | VM1 | Genera `KAFKA_CLUSTER_ID` |
| `render-config.sh` | todas | `envsubst` de `config/**/*.tmpl` |
| `init-dirs.sh` | todas | Crea bind mounts con permisos (Kafka 1000, Postgres 999, Hadoop 1000) |
| `download-jars.sh` | VM1 | Descarga JARs con checksum |
| `wait-for.sh` | todas | Espera `host:port` con timeout |
| `join-cluster.sh` | VM2/VM3 | Espera VM1 (8020, 9870, 8090 y, para `serving`, 9083 y 8080) |
| `start.sh <core\|serving\|all>` | todas | `docker compose --profile X up -d` y espera de healthchecks |
| `stop.sh` / `destroy-data.sh` | todas | `down` sin borrar datos / borrado total con confirmación |
| `verify-services.sh` | todas | Verificación de la VM (sección 11); sale ≠ 0 si falla |
| `init-hdfs.sh`, `publish-spark-jars.sh` | VM1 | Ver 8.1 |
| `init-minio-buckets.sh` | VM1 | `bronze`, `silver`, `gold`, `warehouse` (`mc` por contenedor; fallback `boto3`) |
| `create-kafka-topics.sh` | VM1 | Topics principal y DLQ |
| `init-iceberg-namespaces.sh` | VM1 | `CREATE SCHEMA iceberg.silver/gold` con `location` en MinIO |
| `superset-add-databases.sh` | VM1 | Registra la conexión Trino |
| `yarn-evidence.sh`, `run-queries.sh`, `collect-evidence.sh`, `benchmark.sh` | VM1 | Evidencias, tiempos y `docker stats` muestreado a CSV (uso de recursos de las 3 VMs vía SSH o ejecución local en cada una) |
| `run_pipeline.sh` | VM1 | Sección 9.10 |
| `check-ports.sh` | repo | Detecta puertos duplicados dentro de cada compose |

---

## 11. Orden de despliegue y verificación

```
 1. (todas)    install-docker.sh → check-network.sh → configure-firewall.sh → build-images.sh
 2. (VM1)      gen-cluster-id.sh → copiar KAFKA_CLUSTER_ID al .env de VM2 y VM3
 3. (todas)    .env → render-config.sh → init-dirs.sh
 4. (VM1)      download-jars.sh
 5. (VM1)      start.sh core        # kafka, minio, postgres, namenode, datanode, rm, nm
 6. (VM2,VM3)  join-cluster.sh && start.sh core
 7. (VM1)      verificar: quórum Kafka 3/3 · 3 DataNodes Live · 3 NodeManagers RUNNING
 8. (VM1)      init-hdfs.sh · publish-spark-jars.sh · init-minio-buckets.sh · create-kafka-topics.sh
 9. (VM1)      start.sh serving     # hive-metastore, trino-coordinator, superset
10. (VM2,VM3)  start.sh serving     # trino-worker
11. (VM1)      init-iceberg-namespaces.sh · superset-add-databases.sh
12. (VM1)      smoke_yarn.py (app en YARN) → run_pipeline.sh → run-queries.sh → collect-evidence.sh
```

**`verify-services.sh` — criterios**
- **VM1:** sin contenedores `unhealthy`/`restarting` · NameNode `:9870` · RM `:8090` · MinIO `:9001` con 4 buckets · Kafka `--list` responde · Hive TCP 9083 · Trino `SHOW CATALOGS` → `iceberg`,`hive` · Superset `/health`.
- **VM2/VM3:** DataNode Live en el NameNode · NodeManager RUNNING en el RM · broker en quórum · worker visible en `system.runtime.nodes`.
- **Clúster:** 3 voters KRaft · 3 DataNodes · 3 NodeManagers · Trino 1+2 · app Spark en YARN con containers en los 3 nodos · Bronze ≥ 100.000 registros · Silver deduplicado · 5+1 tablas Gold consultables (`SELECT * FROM iceberg.gold.<t> LIMIT 10`) · 10 consultas OK · 4 dashboards creables.

---

## 12. Documentación y entregables (generar como parte del repo)

| Entregable del enunciado | Archivo |
|---|---|
| Documento de arquitectura y diagramas | `docs/ARQUITECTURA.md` (Mermaid: infraestructura por VM, red/puertos, flujo Medallion, flujo Kafka→Spark/YARN→MinIO→Trino→Superset) |
| 3 Docker Compose + configuraciones | `vm1/`, `vm2/`, `vm3/` |
| Scripts de instalación, configuración y verificación | `vmN/scripts/` |
| Productores, consumidores, generador | `vm1/apps/` |
| Apps Spark y Structured Streaming | `vm1/apps/` |
| Evidencias Bronze/Silver/Gold, Parquet e Iceberg | `evidencias/` (listados de MinIO, `DESCRIBE`/snapshots Iceberg, conteos por capa, muestras) |
| 10 consultas documentadas | `vm1/queries/analiticas.sql` |
| 4 dashboards | `vm1/superset/dashboards.md` + export de Superset (`superset export-dashboards`) |
| Informe de pruebas, rendimiento y recursos | `docs/INFORME_PRUEBAS.md` (plantilla: casos de prueba, resultado esperado/obtenido, tiempos por etapa, throughput Kafka, uso de CPU/RAM por VM). **Sin valores inventados** |
| Manual de instalación y despliegue | `docs/MANUAL_INSTALACION.md` |
| Repositorio organizado | Estructura de la sección 5 |
| Demostración y defensa | `docs/DEFENSA.md` (guion cronometrado + preguntas probables: por qué KRaft, por qué Iceberg, por qué YARN client mode, cómo se garantiza deduplicación, etc.) |

---

## 13. Orden de generación para el agente

1. **Raíz:** `README.md`, `.gitignore`, `CHANGELOG.md`, `docs/*`, `sync-common.sh`, `check-ports.sh`.
2. **Scripts y Dockerfile comunes** → `sync-common.sh` los distribuye.
3. **`vm1/`:** `.env.example` → `docker-compose.yml` → `config/*` y `docker/*` → scripts específicos → `Makefile` → `README.md`.
4. **`vm2/`** y **`vm3/`** (misma estructura, parametrizadas por `.env`).
5. **`vm1/apps`, `queries`, `superset`** (sección 9).
6. **Validación local obligatoria:**
   - `docker compose --env-file .env.example config -q` por VM y por profile.
   - `shellcheck scripts/*.sh`, `bash -n`; `python -m py_compile apps/*.py`.
   - `check-ports.sh` sin duplicados.
   - `grep -RniE "26\.10\.10|minioadmin|Admin123|hive123" .` → solo en `.env.example`/docs como ejemplo.
   - Confirmar que **no** aparezcan: `spark-master`, `spark-worker`, `doris`, `bde2020`.
7. **Informe final** con archivos creados, versiones fijadas, lo validado vs. lo pendiente de validar en las VMs y supuestos.

---

## 14. Prohibiciones

- No agregar componentes fuera de la sección 1 (ver 1.3). No usar `latest`, `"iptables": false` ni `privileged: true`.
- No exponer PostgreSQL, Hive Metastore ni MinIO fuera de `RADMIN_CIDR`.
- No hardcodear IPs, usuarios ni contraseñas fuera de `.env.example`.
- No repetir `KAFKA_NODE_ID`, `node.id` de Trino ni IPs entre VMs.
- No borrar datos en `stop.sh`.
- No inventar resultados de pruebas, capturas ni métricas.

---

## 15. Notas para el equipo humano

- **Recursos:** estimado ~20 GB de RAM en VM1 y ~12 GB en VM2/VM3 con la configuración por defecto. Con menos, baja `YARN_NM_MEMORY_MB` (mínimo ~3072), `MEM_*` y `SPARK_EXECUTOR_INSTANCES`; el streaming y los jobs batch no deben correr a la vez.
- **Red:** valida primero cómo llega la VPN a tus VMs (D-02). Todo lo demás depende de `check-network.sh`.
- **Latencia VPN:** si hay timeouts en Kafka/HDFS/Spark, sube `request.timeout.ms`, `spark.network.timeout` y reintentos antes de cambiar la arquitectura.
- **MinIO:** el YAML de referencia usa `pgsty/silo` (fork comunitario); si cambia la imagen, mantener compatibilidad S3 path-style y `/minio/health/live`.
- **Seguridad:** no uses credenciales de ejemplo de prompts anteriores (`minioadmin`, `hive123`, `Admin123`).