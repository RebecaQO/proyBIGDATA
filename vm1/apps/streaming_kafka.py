"""Spark Structured Streaming sobre YARN: Bronze + Silver validado + Gold ventanas 5m."""

import argparse
import logging
import os
import signal
from typing import List

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.streaming import StreamingQuery
from pyspark.sql.types import (
    ArrayType,
    BooleanType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("streaming_kafka")

EVENTO_SCHEMA = StructType(
    [
        StructField("evento_id", StringType(), True),
        StructField("timestamp", StringType(), True),
        StructField("tipo_evento", StringType(), True),
        StructField(
            "causa",
            StructType(
                [
                    StructField("id_causa", StringType(), True),
                    StructField("nro_expediente", StringType(), True),
                    StructField("materia", StringType(), True),
                    StructField("distrito_judicial", StringType(), True),
                    StructField("juzgado_id", StringType(), True),
                    StructField("juzgado", StringType(), True),
                    StructField("tipo_proceso", StringType(), True),
                    StructField("fecha_ingreso", StringType(), True),
                    StructField("fecha_resolucion", StringType(), True),
                    StructField("estado_actual", StringType(), True),
                ]
            ),
            True,
        ),
        StructField(
            "actuacion",
            StructType(
                [
                    StructField("id_actuacion", StringType(), True),
                    StructField("tipo", StringType(), True),
                    StructField("descripcion", StringType(), True),
                    StructField("usuario_responsable", StringType(), True),
                    StructField("duracion_minutos", IntegerType(), True),
                ]
            ),
            True,
        ),
        StructField(
            "audiencia",
            StructType(
                [
                    StructField("suspendida", BooleanType(), True),
                    StructField("motivo_suspension", StringType(), True),
                ]
            ),
            True,
        ),
        StructField(
            "resolucion",
            StructType(
                [
                    StructField("tipo_resolucion", StringType(), True),
                    StructField("resultado", StringType(), True),
                    StructField("plazo_dias", IntegerType(), True),
                ]
            ),
            True,
        ),
        StructField(
            "sujetos",
            ArrayType(
                StructType(
                    [
                        StructField("rol", StringType(), True),
                        StructField("tipo_persona", StringType(), True),
                        StructField("departamento", StringType(), True),
                    ]
                )
            ),
            True,
        ),
    ]
)

TIPOS_VALIDOS = ["INGRESO_CAUSA", "ACTUACION", "RESOLUCION", "AUDIENCIA"]


def get_bootstrap() -> str:
    vm1 = os.environ.get("VM1_IP", "26.10.10.11")
    vm2 = os.environ.get("VM2_IP", "26.10.10.12")
    vm3 = os.environ.get("VM3_IP", "26.10.10.13")
    return os.environ.get("KAFKA_BOOTSTRAP", f"{vm1}:9092,{vm2}:9092,{vm3}:9092")


def asegurar_tablas_iceberg(spark: SparkSession) -> None:
    spark.sql("CREATE SCHEMA IF NOT EXISTS iceberg.silver LOCATION 's3a://silver/'")
    spark.sql("CREATE SCHEMA IF NOT EXISTS iceberg.gold LOCATION 's3a://gold/'")
    spark.sql(
        """
        CREATE TABLE IF NOT EXISTS iceberg.silver.eventos_validados (
            evento_id STRING,
            event_ts TIMESTAMP,
            tipo_evento STRING,
            id_causa STRING,
            nro_expediente STRING,
            materia STRING,
            distrito_judicial STRING,
            juzgado_id STRING,
            juzgado STRING,
            tipo_proceso STRING,
            fecha_ingreso DATE,
            fecha_resolucion DATE,
            estado_actual STRING,
            id_actuacion STRING,
            tipo_actuacion STRING,
            duracion_minutos INT,
            audiencia_suspendida BOOLEAN,
            motivo_suspension STRING,
            tipo_resolucion STRING,
            resultado_resolucion STRING,
            plazo_dias INT
        )
        USING iceberg
        PARTITIONED BY (materia)
        TBLPROPERTIES ('write.parquet.compression-codec'='snappy')
        """
    )
    spark.sql(
        """
        CREATE TABLE IF NOT EXISTS iceberg.gold.indicadores_ventana (
            ventana_inicio TIMESTAMP,
            ventana_fin TIMESTAMP,
            distrito STRING,
            materia STRING,
            eventos BIGINT,
            ingresos BIGINT,
            resoluciones BIGINT,
            audiencias BIGINT,
            tasa_suspension DOUBLE,
            duracion_prom_actuacion DOUBLE
        )
        USING iceberg
        PARTITIONED BY (distrito)
        TBLPROPERTIES ('write.parquet.compression-codec'='snappy')
        """
    )


def merge_indicadores(batch_df: DataFrame, _batch_id: int) -> None:
    if batch_df.isEmpty():
        return
    batch_df.createOrReplaceTempView("tmp_indicadores_ventana")
    batch_df.sparkSession.sql(
        """
        MERGE INTO iceberg.gold.indicadores_ventana AS t
        USING tmp_indicadores_ventana AS s
        ON t.ventana_inicio = s.ventana_inicio
           AND t.ventana_fin = s.ventana_fin
           AND t.distrito = s.distrito
           AND t.materia = s.materia
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
        """
    )


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Structured Streaming Kafka -> Medallion")
    parser.add_argument("--available-now", action="store_true", help="Procesa lo disponible y termina")
    parser.add_argument("--topic", default="eventos-judiciales", help="Tópico Kafka")
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    spark = SparkSession.builder.appName("Judicial-Streaming-Kafka").getOrCreate()
    asegurar_tablas_iceberg(spark)

    raw_stream = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", get_bootstrap())
        .option("subscribe", args.topic)
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "false")
        .load()
    )

    parsed = raw_stream.select(
        F.col("value").cast("string").alias("raw_value"),
        F.col("partition").alias("kafka_partition"),
        F.col("offset").alias("kafka_offset"),
        F.col("timestamp").alias("kafka_timestamp"),
        F.from_json(F.col("value").cast("string"), EVENTO_SCHEMA).alias("data"),
    )

    # 1. Bronze crudo en MinIO
    bronze_df = parsed.select(
        "raw_value",
        "kafka_partition",
        "kafka_offset",
        "kafka_timestamp",
        "data.*",
        F.current_timestamp().alias("_ingest_ts"),
    ).withColumn(
        "event_ts_parsed", F.to_timestamp("timestamp")
    ).withColumn(
        "materia", F.coalesce(F.upper(F.col("causa.materia")), F.lit("DESCONOCIDA"))
    ).withColumn(
        "anio", F.coalesce(F.year("event_ts_parsed"), F.year(F.current_timestamp()))
    ).withColumn(
        "mes", F.coalesce(F.month("event_ts_parsed"), F.month(F.current_timestamp()))
    ).withColumn(
        "dia", F.coalesce(F.dayofmonth("event_ts_parsed"), F.dayofmonth(F.current_timestamp()))
    )

    trigger_opts = {"availableNow": True} if args.available_now else {"processingTime": "30 seconds"}

    q_bronze = (
        bronze_df.writeStream.format("parquet")
        .option("path", "s3a://bronze/eventos_judiciales/")
        .option("checkpointLocation", "s3a://bronze/checkpoints/eventos_judiciales/")
        .partitionBy("materia", "anio", "mes", "dia")
        .trigger(**trigger_opts)
        .start()
    )

    # 2. Validación, normalización y deduplicación
    base_val = parsed.select(
        F.col("raw_value"),
        F.col("data.evento_id").alias("evento_id"),
        F.to_timestamp("data.timestamp").alias("event_ts"),
        F.upper(F.col("data.tipo_evento")).alias("tipo_evento"),
        F.col("data.causa.id_causa").alias("id_causa"),
        F.col("data.causa.nro_expediente").alias("nro_expediente"),
        F.upper(F.col("data.causa.materia")).alias("materia"),
        F.upper(F.col("data.causa.distrito_judicial")).alias("distrito_judicial"),
        F.col("data.causa.juzgado_id").alias("juzgado_id"),
        F.col("data.causa.juzgado").alias("juzgado"),
        F.upper(F.col("data.causa.tipo_proceso")).alias("tipo_proceso"),
        F.to_date("data.causa.fecha_ingreso").alias("fecha_ingreso"),
        F.to_date("data.causa.fecha_resolucion").alias("fecha_resolucion"),
        F.upper(F.col("data.causa.estado_actual")).alias("estado_actual"),
        F.col("data.actuacion.id_actuacion").alias("id_actuacion"),
        F.upper(F.col("data.actuacion.tipo")).alias("tipo_actuacion"),
        F.col("data.actuacion.duracion_minutos").alias("duracion_minutos"),
        F.coalesce(F.col("data.audiencia.suspendida"), F.lit(False)).alias("audiencia_suspendida"),
        F.col("data.audiencia.motivo_suspension").alias("motivo_suspension"),
        F.col("data.resolucion.tipo_resolucion").alias("tipo_resolucion"),
        F.col("data.resolucion.resultado").alias("resultado_resolucion"),
        F.col("data.resolucion.plazo_dias").alias("plazo_dias"),
    ).withColumn(
        "motivo_rechazo",
        F.when(F.col("evento_id").isNull(), F.lit("evento_id_nulo"))
        .when(F.col("event_ts").isNull(), F.lit("timestamp_invalido"))
        .when(F.col("id_causa").isNull() | (F.trim(F.col("id_causa")) == ""), F.lit("id_causa_vacio"))
        .when(~F.col("tipo_evento").isin(TIPOS_VALIDOS), F.lit("tipo_evento_invalido"))
        .when(F.col("fecha_ingreso").isNotNull() & (F.col("fecha_ingreso") > F.to_date("event_ts")), F.lit("fecha_futura"))
        .otherwise(F.lit(None)),
    )

    rechazados_df = base_val.filter(F.col("motivo_rechazo").isNotNull()).select(
        "evento_id", "motivo_rechazo", "raw_value", F.current_timestamp().alias("_rejected_ts")
    )
    q_rechazados = (
        rechazados_df.writeStream.format("parquet")
        .option("path", "s3a://bronze/rechazados/")
        .option("checkpointLocation", "s3a://bronze/checkpoints/rechazados/")
        .trigger(**trigger_opts)
        .start()
    )

    validos_df = (
        base_val.filter(F.col("motivo_rechazo").isNull())
        .drop("raw_value", "motivo_rechazo")
        .withWatermark("event_ts", "10 minutes")
        .dropDuplicates(["evento_id", "event_ts"])
    )

    q_silver = (
        validos_df.writeStream.format("iceberg")
        .outputMode("append")
        .option("checkpointLocation", "s3a://silver/checkpoints/eventos_validados/")
        .trigger(**trigger_opts)
        .toTable("iceberg.silver.eventos_validados")
    )

    # 3. Indicadores por ventana de 5 minutos en Gold
    indicadores_df = (
        validos_df.groupBy(
            F.window("event_ts", "5 minutes").alias("w"),
            F.col("distrito_judicial").alias("distrito"),
            F.col("materia"),
        )
        .agg(
            F.count("*").alias("eventos"),
            F.sum(F.when(F.col("tipo_evento") == "INGRESO_CAUSA", 1).otherwise(0)).alias("ingresos"),
            F.sum(F.when(F.col("tipo_evento") == "RESOLUCION", 1).otherwise(0)).alias("resoluciones"),
            F.sum(F.when(F.col("tipo_evento") == "AUDIENCIA", 1).otherwise(0)).alias("audiencias"),
            F.avg(
                F.when(
                    F.col("tipo_evento") == "AUDIENCIA",
                    F.when(F.col("audiencia_suspendida"), 1.0).otherwise(0.0),
                )
            ).alias("tasa_suspension"),
            F.avg("duracion_minutos").alias("duracion_prom_actuacion"),
        )
        .select(
            F.col("w.start").alias("ventana_inicio"),
            F.col("w.end").alias("ventana_fin"),
            "distrito",
            "materia",
            "eventos",
            "ingresos",
            "resoluciones",
            "audiencias",
            F.coalesce(F.col("tasa_suspension"), F.lit(0.0)).alias("tasa_suspension"),
            F.coalesce(F.col("duracion_prom_actuacion"), F.lit(0.0)).alias("duracion_prom_actuacion"),
        )
    )

    q_gold = (
        indicadores_df.writeStream.outputMode("update")
        .foreachBatch(merge_indicadores)
        .option("checkpointLocation", "s3a://gold/checkpoints/indicadores_ventana/")
        .trigger(**trigger_opts)
        .start()
    )

    queries: List[StreamingQuery] = [q_bronze, q_rechazados, q_silver, q_gold]

    def detener(_signum: int, _frame: object) -> None:
        logger.info("Señal de parada recibida; deteniendo consultas streaming...")
        for q in queries:
            if q.isActive:
                q.stop()

    signal.signal(signal.SIGTERM, detener)
    signal.signal(signal.SIGINT, detener)

    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
