# Arquitectura de la Plataforma Big Data Judicial Boliviano

Este documento describe la arquitectura distribuida de la plataforma sobre 3 máquinas virtuales Ubuntu Server, su topología de red y puertos, el flujo de datos bajo la arquitectura Medallion (Bronze, Silver, Gold) y el pipeline completo de extremo a extremo.

## 1. Infraestructura por VM

```mermaid
flowchart TB
  subgraph VM1["VM1 — Coordinación, Data Lake y Analítica (26.10.10.11)"]
    NN["HDFS NameNode\n:8020 / :9870"]
    DN1["HDFS DataNode 1\n:9864 / :9866"]
    RM["YARN ResourceManager\n:8032 / :8090"]
    NM1["YARN NodeManager 1\n:45454 / :8042"]
    K1["Kafka Broker 1 (KRaft)\n:9092 / :9093"]
    MINIO["MinIO (S3)\n:9000 / :9001"]
    PG["PostgreSQL\n:5432 (local/bridge)"]
    HMS["Hive Metastore\n:9083"]
    TC["Trino Coordinator\n:8080"]
    SUP["Apache Superset\n:8088"]
    SC["spark-client (tools)\nDriver YARN / Python"]
  end

  subgraph VM2["VM2 — Almacenamiento y Procesamiento (26.10.10.12)"]
    DN2["HDFS DataNode 2\n:9864 / :9866"]
    NM2["YARN NodeManager 2\n:45454 / :8042"]
    K2["Kafka Broker 2 (KRaft)\n:9092 / :9093"]
    TW2["Trino Worker 2\n:8080"]
  end

  subgraph VM3["VM3 — Almacenamiento y Procesamiento (26.10.10.13)"]
    DN3["HDFS DataNode 3\n:9864 / :9866"]
    NM3["YARN NodeManager 3\n:45454 / :8042"]
    K3["Kafka Broker 3 (KRaft)\n:9092 / :9093"]
    TW3["Trino Worker 3\n:8080"]
  end

  VM1 <-->|"Red VPN (RADMIN_CIDR)"| VM2
  VM1 <-->|"Red VPN (RADMIN_CIDR)"| VM3
  VM2 <-->|"Red VPN (RADMIN_CIDR)"| VM3
```

## 2. Red, Modos de Red y Puertos

- Cada VM posee su red Docker bridge local (`bigdata`) para servicios aislados con puertos publicados únicamente en `${SELF_IP}` (la IP de la interfaz VPN).
- Los servicios **Hadoop (NameNode, DataNode, ResourceManager, NodeManager)** y `spark-client` utilizan `network_mode: host` escuchando en `${SELF_IP}` para que los *executors* de Spark sobre YARN puedan comunicarse directamente entre nodos (shuffle y BlockManager).
- PostgreSQL solo escucha en `127.0.0.1` y en la red bridge interna de VM1 (`bigdata`), sin exposición hacia la VPN ni internet.

```mermaid
flowchart LR
  subgraph VPN["Red VPN (26.0.0.0/8) + UFW / DOCKER-USER"]
    direction LR
    S1["Kafka 1/2/3\n9092 (clientes) · 9093 (KRaft)"]
    S2["HDFS (host)\n8020 RPC · 9870 UI · 9864-9867 DN"]
    S3["YARN (host)\n8032 RPC · 8090 UI · 45454 NM · 13562 Shuffle"]
    S4["Spark Driver (host)\n7078 Driver · 7079 BlockMgr · 4040 UI"]
    S5["MinIO 9000/9001 · Hive 9083"]
    S6["Trino 8080 · Superset 8088"]
  end
```

## 3. Flujo Medallion (Bronze → Silver → Gold)

```mermaid
flowchart LR
  subgraph Fuentes["Fuentes Sintéticas"]
    F1["Eventos Judiciales\n(Kafka JSON)"]
    F2["Catálogo Juzgados\n(CSV)"]
    F3["Población Distrito\n(CSV)"]
    F4["Causas Históricas\n(JSON Lines)"]
  end

  subgraph HDFS["HDFS (Zona de Aterrizaje)"]
    HL["/landing/csv\n/landing/json"]
  end

  subgraph Bronze["Capa Bronze (MinIO s3a://bronze/)"]
    B1["eventos_judiciales/\n(partición materia/año/mes/día)"]
    B2["csv/catalogo_juzgados/"]
    B3["csv/poblacion_distrito/"]
    B4["json/causas_historicas/"]
    BR["rechazados/ (inválidos)"]
  end

  subgraph Silver["Capa Silver (Iceberg s3a://silver/ · Parquet+Snappy)"]
    SV1["iceberg.silver.eventos_validados"]
    SV2["iceberg.silver.causas"]
    SV3["iceberg.silver.actuaciones"]
    SV4["iceberg.silver.resoluciones"]
    SV5["iceberg.silver.audiencias"]
  end

  subgraph Gold["Capa Gold (Iceberg s3a://gold/ · Parquet+Snappy)"]
    G1["carga_por_juzgado"]
    G2["tiempos_procesales"]
    G3["tendencia_mensual_causas"]
    G4["audiencias_y_suspensiones"]
    G5["top_juzgados_retardacion"]
    G6["indicadores_ventana (streaming)"]
  end

  F1 --> B1
  F2 --> HL --> B2
  F3 --> HL --> B3
  F4 --> HL --> B4

  B1 --> SV1
  B1 --> BR
  B1 & B2 & B3 & B4 --> SV2 & SV3 & SV4 & SV5

  SV1 --> G6
  SV2 & SV3 & SV4 & SV5 --> G1 & G2 & G3 & G4 & G5
```

## 4. Flujo End-to-End (Kafka → Spark/YARN → MinIO → Trino → Superset)

```mermaid
sequenceDiagram
  autonumber
  participant Gen as generador_eventos.py / productor_kafka.py
  participant Kaf as Kafka KRaft (3 Brokers)
  participant Con as consumidor_kafka.py (DLQ)
  participant Str as Spark Structured Streaming (YARN)
  participant Min as MinIO (S3A)
  participant Bat as Spark Batch ETL (YARN)
  participant HMS as Hive Metastore + Postgres
  participant Tri as Trino (1 Coord + 2 Workers)
  participant Sup as Apache Superset

  Gen->>Kaf: Publica >= 100.000 eventos JSON (acks=all)
  Kaf-->>Con: Consume grupo grp-validador (envía inválidos a DLQ)
  Kaf-->>Str: readStream en tiempo real
  Str->>Min: Escribe Bronze crudo + rechazados
  Str->>Min: Escribe iceberg.silver.eventos_validados
  Str->>Min: MERGE INTO iceberg.gold.indicadores_ventana (ventanas 5m)
  Bat->>Min: Lee Bronze (eventos + CSV + JSON) y ejecuta JOINs
  Bat->>Min: Escribe tablas Silver y Gold (Iceberg Parquet+Snappy)
  Bat->>HMS: Registra metadatos y snapshots Iceberg
  Tri->>HMS: Consulta catálogo iceberg / hive
  Tri->>Min: Lee archivos Parquet vía S3 nativo
  Sup->>Tri: Ejecuta consultas SQL de los 4 dashboards
```
