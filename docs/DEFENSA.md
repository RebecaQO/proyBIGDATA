# Guion de Demostración y Defensa Técnica

## 1. Guion de demostración cronometrado (12–15 minutos)

| Tiempo | Bloque | Qué mostrar en vivo |
|---|---|---|
| **0:00 – 2:00** | Arquitectura y clúster físico | Mostrar `docker ps` en VM1/VM2/VM3, NameNode UI (`:9870`, 3 DataNodes Live), YARN RM UI (`:8090`, 3 NodeManagers RUNNING) y `kafka-metadata-quorum.sh` (3 voters KRaft). |
| **2:00 – 4:30** | Ingesta y tiempo real | Mostrar los tópicos en Kafka (`eventos-judiciales` y `eventos-judiciales-dlq`), lanzar `streaming_kafka.py` en YARN y ejecutar `productor_kafka.py` + `consumidor_kafka.py` demostrando throughput, DLQ y escritura en tiempo real. |
| **4:30 – 7:30** | Data Lake y Medallion (MinIO + Iceberg) | Mostrar MinIO Console (`:9001`) con los buckets `bronze`, `silver`, `gold` y `warehouse`. En Trino/Spark SQL mostrar `DESCRIBE` y snapshots de `iceberg.silver.causas` e `iceberg.gold.carga_por_juzgado`, destacando la reducción/limpieza de Bronze → Silver → Gold. |
| **7:30 – 10:00** | Spark sobre YARN y Trino SQL | Mostrar la app finalizada en YARN RM UI (`:8090`) con contenedores en los 3 nodos. Ejecutar 2–3 consultas de `queries/analiticas.sql` en Trino (`RANK()`, `LAG()`, `approx_percentile`). |
| **10:00 – 13:00** | Apache Superset | Abrir Superset (`:8088`), mostrar la conexión `trino://.../iceberg/gold` y recorrer los **4 dashboards** judiciales explicando métricas de carga, tiempos, tendencia y alerta de retardación. |
| **13:00 – 15:00** | Cierre y preguntas | Resumen de evidencias en `evidencias/` y ronda de preguntas técnicas. |

## 2. Preguntas técnicas probables y respuestas clave

1. **¿Por qué Kafka en modo KRaft y no ZooKeeper?**
   - KRaft elimina la dependencia externa de ZooKeeper, simplifica la topología (solo 3 contenedores Kafka actuando como `broker,controller`), reduce consumo de RAM y acelera la recuperación de metadatos mediante quórum Raft (mayoría 2 de 3).
2. **¿Por qué Apache Iceberg sobre MinIO en lugar de solo archivos Parquet sueltos?**
   - Iceberg aporta transacciones ACID, *schema evolution*, *partition evolution*, *time travel* (snapshots) y `MERGE INTO` nativo para actualizaciones incrementales y ventanas de streaming, manteniendo el almacenamiento columnar Parquet + Snappy en MinIO.
3. **¿Por qué Spark corre sobre YARN en modo `client` y con imagen propia?**
   - El enunciado exige ejecutar Spark sobre YARN. El modo `client` mantiene el driver en `spark-client` (VM1) con acceso directo a archivos locales y consola, mientras los executors se distribuyen en los 3 NodeManagers. Usar la misma imagen `judicial/hadoop-spark:1.0` garantiza paridad exacta de Java 11 y Python 3.10 entre driver y executors.
4. **¿Por qué Hadoop y `spark-client` usan `network_mode: host`?**
   - Los executors corren dentro de contenedores lanzados por los NodeManagers en las 3 VMs y necesitan anunciarse con la IP VPN (`SELF_IP`) para shuffle y BlockManager. Con red `bridge`, anunciarían IPs internas inalcanzables entre hosts.
5. **¿Cómo se garantiza la deduplicación de eventos y causas?**
   - En tiempo real (`streaming_kafka.py`): `withWatermark("timestamp", "10 minutes")` + `dropDuplicates(["evento_id", "timestamp"])` y `MERGE INTO` por clave de ventana en `indicadores_ventana`. En batch (`silver_etl.py`): `dropDuplicates(["evento_id"])` para eventos y `row_number()` particionado por `id_causa` ordenado por `timestamp` descendente para conservar el estado más reciente de cada causa.
6. **¿Cómo se maneja la suciedad controlada y los datos inválidos?**
   - El generador introduce ~1–2 % de anomalías rastreables (`id_causa` nulo, duplicados, tipos inválidos, minúsculas). El consumidor `grp-validador` deriva inválidos a `eventos-judiciales-dlq`, el streaming los separa en `s3a://bronze/rechazados/` con el motivo, y `silver_etl.py` registra métricas de calidad en `s3a://silver/_quality/`.
7. **¿Por qué `timestamp` es actual y `fecha_ingreso` es histórica?**
   - Para simular un flujo en tiempo real realista (eventos emitidos hoy sobre causas ingresadas meses atrás) sin que el `watermark` de Structured Streaming descarte los eventos por retraso.
