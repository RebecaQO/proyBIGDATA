# Ejecución y Verificación de Spark sobre YARN

En esta plataforma **Apache Spark no utiliza un clúster Standalone**. Todas las aplicaciones Spark (ingesta Bronze, Structured Streaming, ETL Silver, datasets Gold y Spark SQL) se ejecutan sobre **YARN** en modo `client`, lanzadas desde el contenedor `spark-client` en **VM1**.

## 1. Arquitectura de ejecución

- **Driver**: corre dentro de `spark-client` (en VM1, `network_mode: host`), exponiendo `spark.driver.host=${VM1_IP}`, `spark.driver.port=7078` y `spark.blockManager.port=7079`.
- **ApplicationMaster y Executors**: YARN los distribuye entre los **3 NodeManagers** (VM1, VM2 y VM3).
- **JARs distribuidos**: los NodeManagers no necesitan Spark instalado localmente; descargan los JARs desde `hdfs://${VM1_IP}:8020/spark/jars/*.jar` (publicados por `scripts/publish-spark-jars.sh`).

## 2. Dimensionamiento de recursos en YARN

Con `YARN_NM_MEMORY_MB=4096` y `YARN_NM_VCORES=2` por nodo, la capacidad total del clúster es de **12.288 MB** y **6 vCores** distribuidos en 3 NodeManagers.

| Carga de trabajo | Executors | Memoria por executor | Overhead | AM | Estrategia |
|---|---|---|---|---|---|
| **Structured Streaming** (`streaming_kafka.py`) | 2 | `1g` | `384m` | `512m` | Corre en paralelo con `generador_eventos.py` y `productor_kafka.py`. |
| **Jobs Batch** (`ingesta_archivos_bronze.py`, `silver_etl.py`, `gold_datasets.py`, `analisis_sparksql.py`) | 2–3 | `1g` | `384m` | `512m` | Ejecutar **con el streaming detenido** (como hace `run_pipeline.sh`) para evitar saturar la cola de YARN. |

## 3. Aplicación demostrativa en YARN (`smoke_yarn.py`)

Para demostrar que Spark distribuye trabajo real en los 3 nodos YARN:

```bash
docker compose --profile tools exec -T spark-client \
  spark-submit --master yarn --deploy-mode client \
  /opt/apps/smoke_yarn.py
```

El script realiza un procesamiento distribuido (cálculo paralelo en particiones y escritura de verificación en `s3a://bronze/_smoke_yarn/`) e imprime el `ApplicationId` asignado por YARN.

## 4. Captura de evidencias de YARN

El script `vm1/scripts/yarn-evidence.sh` automatiza la recolección de pruebas para la última aplicación o un `application_id` específico:

```bash
./scripts/yarn-evidence.sh [application_id]
```

Captura y guarda en `evidencias/`:
- `yarn node -list` (3 NodeManagers en estado `RUNNING`).
- `yarn application -list -appStates ALL`.
- `yarn application -status <application_id>`.
- `yarn logs -applicationId <application_id>` (mostrando contenedores ejecutados en VM1, VM2 y VM3).
- Resumen de nodos que alojaron contenedores durante la ejecución.
