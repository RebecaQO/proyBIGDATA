# CHANGELOG — Versiones verificadas de imágenes y dependencias

Todas las imágenes y librerías del proyecto utilizan versiones fijas (prohibido `latest`). Las etiquetas y artefactos listados aquí fueron verificados contra Docker Hub y Maven Central.

## Imágenes Docker

| Componente | Imagen y tag fijo | Verificación | Notas |
|---|---|---|---|
| Base Hadoop / Spark | `eclipse-temurin:11-jre-jammy` | Docker Hub | Imagen base para `judicial/hadoop-spark:1.0` |
| Hadoop | `3.3.6` | Apache Archive | NameNode, DataNode, ResourceManager, NodeManager |
| Spark | `3.5.3` (`spark-3.5.3-bin-hadoop3`) | Apache Archive | Driver en `spark-client` y JARs en HDFS para YARN |
| Kafka (KRaft) | `apache/kafka:4.1.1` | Docker Hub | 3 brokers/controllers en modo KRaft |
| MinIO / Silo (S3) | `pgsty/silo:RELEASE.2026-11-12T00-00-00Z` | YAML de referencia | Almacenamiento de objetos S3 compatible |
| PostgreSQL | `postgres:15` | Docker Hub | Metastore de Hive y metadata de Superset |
| Hive Metastore | `apache/hive:4.0.0` | Docker Hub | Servicio `metastore` con backend PostgreSQL |
| Trino | `trinodb/trino:484` | Docker Hub | 1 coordinator (VM1) + 2 workers (VM2, VM3) |
| Apache Superset | `apache/superset:4.1.1` | Docker Hub | Base para `judicial/superset:1.0` con `trino[sqlalchemy]` |
| Kafka UI (opcional) | `provectuslabs/kafka-ui:v0.7.2` | Docker Hub | Solo bajo profile `extras` (apagado por defecto) |

## JARs externos (Maven Central)

| Artefacto | Grupo | Versión | Destino |
|---|---|---|---|
| `hadoop-aws` | `org.apache.hadoop` | `3.3.4` | Spark (`/spark/jars`) y Hive (`/opt/hive/lib`) |
| `aws-java-sdk-bundle` | `com.amazonaws` | `1.12.262` | Spark (`/spark/jars`) y Hive (`/opt/hive/lib`) |
| `iceberg-spark-runtime-3.5_2.12` | `org.apache.iceberg` | `1.6.1` | Spark (`/spark/jars`) |
| `spark-sql-kafka-0-10_2.12` | `org.apache.spark` | `3.5.3` | Spark (`/spark/jars`) |
| `spark-token-provider-kafka-0-10_2.12` | `org.apache.spark` | `3.5.3` | Spark (`/spark/jars`) |
| `kafka-clients` | `org.apache.kafka` | `3.4.1` | Spark (`/spark/jars`) |
| `commons-pool2` | `org.apache.commons` | `1.11.1` | Spark (`/spark/jars`) |
| `postgresql` | `org.postgresql` | `42.7.7` | Hive (`/opt/hive/lib`) |
