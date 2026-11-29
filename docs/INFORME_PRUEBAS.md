# Informe de Pruebas, Rendimiento y Uso de Recursos

> **Nota:** Plantilla de evidencias. Complete los campos marcados con `[PENDIENTE]` únicamente con los datos reales generados por `scripts/verify-services.sh`, `scripts/run_pipeline.sh`, `scripts/benchmark.sh` y `scripts/collect-evidence.sh` tras ejecutar el despliegue en las 3 VMs. **No inventar mediciones.**

## 1. Datos de la ejecución

- **Fecha y hora de prueba**: `[PENDIENTE]`
- **VM1 IP / Specs**: `[PENDIENTE]`
- **VM2 IP / Specs**: `[PENDIENTE]`
- **VM3 IP / Specs**: `[PENDIENTE]`
- **Versión del repositorio (commit)**: `[PENDIENTE]`

## 2. Casos de prueba funcionales

| ID | Caso de prueba | Criterio de aceptación | Resultado obtenido | Evidencia asociada |
|---|---|---|---|---|
| **CP-01** | Red VPN y firewall | Ping y `nc -z` exitosos entre VM1, VM2 y VM3; UFW activo | `[PENDIENTE]` | `evidencias/network_*.txt` |
| **CP-02** | Quórum Kafka KRaft | 3 voters activos en `kafka-metadata-quorum.sh describe --status` | `[PENDIENTE]` | `evidencias/kafka_quorum.txt` |
| **CP-03** | Clúster HDFS distribuido | 3 DataNodes Live en NameNode UI y `hdfs dfsadmin -report` | `[PENDIENTE]` | `evidencias/hdfs_report.txt` |
| **CP-04** | Clúster YARN + Spark | 3 NodeManagers RUNNING; `smoke_yarn.py` usa contenedores en los 3 nodos | `[PENDIENTE]` | `evidencias/yarn_*.txt` |
| **CP-05** | Ingesta Kafka + DLQ | `>= 100.000` eventos publicados; `consumidor_kafka.py` envía inválidos a DLQ | `[PENDIENTE]` | `evidencias/pipeline_resumen.txt` |
| **CP-06** | Structured Streaming | Bronze poblado + `eventos_validados` + `indicadores_ventana` (ventanas 5 min) | `[PENDIENTE]` | `evidencias/conteos_capas.txt` |
| **CP-07** | Medallion Silver & Gold | 5 tablas Silver + 5+1 tablas Gold en Iceberg (Parquet+Snappy) con datos | `[PENDIENTE]` | `evidencias/iceberg_describe.txt` |
| **CP-08** | Consultas analíticas Trino | 10 consultas en `queries/analiticas.sql` ejecutadas sin error y con filas | `[PENDIENTE]` | `evidencias/queries_resultados/` |
| **CP-09** | Dashboards Superset | 4 dashboards conectados a `iceberg/gold` renderizando correctamente | `[PENDIENTE]` | Capturas / export Superset |

## 3. Tiempos por etapa del pipeline (`run_pipeline.sh`)

| Etapa | Duración (s) | Registros procesados | Observaciones |
|---|---|---|---|
| Generación de fuentes + subida HDFS + Bronze batch | `[PENDIENTE]` | `[PENDIENTE]` | |
| Generación + publicación Kafka (`>= 100.000` eventos) | `[PENDIENTE]` | `[PENDIENTE]` | Throughput: `[PENDIENTE]` msg/s |
| Structured Streaming (hasta drenar Bronze) | `[PENDIENTE]` | `[PENDIENTE]` | |
| `silver_etl.py` (batch sobre YARN) | `[PENDIENTE]` | `[PENDIENTE]` | |
| `gold_datasets.py` (batch sobre YARN) | `[PENDIENTE]` | `[PENDIENTE]` | |
| `analisis_sparksql.py` | `[PENDIENTE]` | `[PENDIENTE]` | |
| **Tiempo total E2E** | `[PENDIENTE]` | — | |

## 4. Uso de CPU y memoria por VM (`benchmark.sh` / `docker stats`)

Adjuntar resumen del CSV generado en `evidencias/docker_stats_*.csv`:

| VM | Servicio | CPU % promedio / pico | Memoria usada / límite (`mem_limit`) |
|---|---|---|---|
| VM1 | `kafka`, `minio`, `postgres`, `hive-metastore`, `namenode`, `datanode`, `resourcemanager`, `nodemanager`, `trino-coordinator`, `superset` | `[PENDIENTE]` | `[PENDIENTE]` |
| VM2 | `kafka`, `datanode`, `nodemanager`, `trino-worker` | `[PENDIENTE]` | `[PENDIENTE]` |
| VM3 | `kafka`, `datanode`, `nodemanager`, `trino-worker` | `[PENDIENTE]` | `[PENDIENTE]` |
