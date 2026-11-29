"""Generación de las 5 tablas analíticas Gold (Iceberg Parquet+Snappy) sobre YARN."""

import logging
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("gold_datasets")


def escribir_gold(df: DataFrame, tabla: str, particion: str) -> None:
    (
        df.writeTo(tabla)
        .partitionedBy(F.col(particion))
        .tableProperty("write.parquet.compression-codec", "snappy")
        .createOrReplace()
    )
    logger.info("Tabla Gold escrita: %s (%d filas)", tabla, df.count())


def main() -> None:
    spark = SparkSession.builder.appName("Judicial-Gold-Datasets").getOrCreate()
    spark.sql("CREATE SCHEMA IF NOT EXISTS iceberg.gold LOCATION 's3a://gold/'")

    causas = spark.table("iceberg.silver.causas")
    resoluciones = spark.table("iceberg.silver.resoluciones")
    audiencias = spark.table("iceberg.silver.audiencias")

    causas_p = causas.withColumn("periodo", F.date_format("fecha_ingreso", "yyyy-MM"))

    # 1. carga_por_juzgado
    carga = (
        causas_p.groupBy("distrito_judicial", "materia", "juzgado", "periodo")
        .agg(
            F.count("*").alias("total_causas_ingresadas"),
            F.sum(F.when(F.col("estado_actual").isin("RESUELTO", "ARCHIVADO"), 1).otherwise(0)).alias(
                "total_causas_resueltas"
            ),
            F.sum(F.when(F.col("estado_actual").isin("EN_TRAMITE", "EN_APELACION"), 1).otherwise(0)).alias(
                "total_en_tramite"
            ),
            F.max("poblacion_estimada").alias("poblacion"),
        )
        .withColumnRenamed("distrito_judicial", "distrito")
        .withColumn(
            "tasa_resolucion",
            F.when(
                F.col("total_causas_ingresadas") > 0,
                F.col("total_causas_resueltas") / F.col("total_causas_ingresadas"),
            ).otherwise(0.0),
        )
        .withColumn(
            "causas_por_100k_hab",
            F.when(
                F.col("poblacion").isNotNull() & (F.col("poblacion") > 0),
                (F.col("total_causas_ingresadas") * 100000.0) / F.col("poblacion"),
            ).otherwise(0.0),
        )
        .select(
            "distrito",
            "materia",
            "juzgado",
            "total_causas_ingresadas",
            "total_causas_resueltas",
            "total_en_tramite",
            "tasa_resolucion",
            "causas_por_100k_hab",
            "periodo",
        )
    )
    escribir_gold(carga, "iceberg.gold.carga_por_juzgado", "periodo")

    # 2. tiempos_procesales
    tiempos = (
        resoluciones.withColumn("periodo", F.date_format("fecha_resolucion", "yyyy-MM"))
        .groupBy("materia", "distrito_judicial", "tipo_proceso", "periodo")
        .agg(
            F.avg("plazo_dias").alias("avg_plazo_dias"),
            F.percentile_approx("plazo_dias", 0.5).cast("double").alias("median_plazo_dias"),
            F.percentile_approx("plazo_dias", 0.9).cast("double").alias("p90_plazo_dias"),
            F.count("*").alias("total_resoluciones"),
        )
        .withColumnRenamed("distrito_judicial", "distrito")
    )
    escribir_gold(tiempos, "iceberg.gold.tiempos_procesales", "periodo")

    # 3. tendencia_mensual_causas
    w_mom = Window.partitionBy("materia", "distrito").orderBy("periodo")
    tendencia = (
        causas_p.groupBy("periodo", "materia", F.col("distrito_judicial").alias("distrito"))
        .agg(
            F.count("*").alias("causas_ingresadas"),
            F.sum(F.when(F.col("estado_actual").isin("RESUELTO", "ARCHIVADO"), 1).otherwise(0)).alias(
                "causas_resueltas"
            ),
            F.sum(F.when(F.col("estado_actual").isin("EN_TRAMITE", "EN_APELACION"), 1).otherwise(0)).alias(
                "causas_pendientes"
            ),
        )
        .withColumn("prev_ing", F.lag("causas_ingresadas").over(w_mom))
        .withColumn(
            "variacion_mom",
            F.when(
                F.col("prev_ing").isNotNull() & (F.col("prev_ing") > 0),
                (F.col("causas_ingresadas") - F.col("prev_ing")) / F.col("prev_ing"),
            ).otherwise(0.0),
        )
        .drop("prev_ing")
    )
    escribir_gold(tendencia, "iceberg.gold.tendencia_mensual_causas", "periodo")

    # 4. audiencias_y_suspensiones
    motivos_df = (
        audiencias.filter(F.col("suspendida") & F.col("motivo_suspension").isNotNull())
        .groupBy("distrito_judicial", "materia", "motivo_suspension")
        .count()
        .withColumn(
            "rn",
            F.row_number().over(
                Window.partitionBy("distrito_judicial", "materia").orderBy(F.col("count").desc())
            ),
        )
        .filter(F.col("rn") == 1)
        .select(
            "distrito_judicial",
            "materia",
            F.col("motivo_suspension").alias("motivo_principal"),
        )
    )
    aud_gold = (
        audiencias.groupBy("distrito_judicial", "materia")
        .agg(
            F.count("*").alias("total_audiencias"),
            F.sum(F.when(F.col("suspendida"), 1).otherwise(0)).alias("audiencias_suspendidas"),
        )
        .join(motivos_df, ["distrito_judicial", "materia"], "left")
        .withColumnRenamed("distrito_judicial", "distrito")
        .withColumn(
            "tasa_suspension",
            F.when(
                F.col("total_audiencias") > 0,
                F.col("audiencias_suspendidas") / F.col("total_audiencias"),
            ).otherwise(0.0),
        )
        .select(
            "distrito",
            "materia",
            "total_audiencias",
            "audiencias_suspendidas",
            "tasa_suspension",
            F.coalesce("motivo_principal", F.lit("NINGUNO")).alias("motivo_principal"),
        )
    )
    escribir_gold(aud_gold, "iceberg.gold.audiencias_y_suspensiones", "distrito")

    # 5. top_juzgados_retardacion
    antiguas = causas.filter(
        F.col("estado_actual").isin("EN_TRAMITE", "EN_APELACION")
        & (F.datediff(F.current_date(), F.col("fecha_ingreso")) > 365)
    ).withColumn("dias_retraso", F.datediff(F.current_date(), F.col("fecha_ingreso")) - 365)

    w_rank = Window.partitionBy("distrito").orderBy(
        F.col("total_causas_antiguas").desc(), F.col("promedio_dias_retraso").desc()
    )
    retardacion = (
        antiguas.groupBy(F.col("distrito_judicial").alias("distrito"), "juzgado", "materia")
        .agg(
            F.count("*").alias("total_causas_antiguas"),
            F.avg("dias_retraso").alias("promedio_dias_retraso"),
        )
        .withColumn("ranking", F.dense_rank().over(w_rank))
    )
    escribir_gold(retardacion, "iceberg.gold.top_juzgados_retardacion", "distrito")

    spark.stop()


if __name__ == "__main__":
    main()
