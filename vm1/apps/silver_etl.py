"""ETL batch Bronze -> Silver (Iceberg Parquet+Snappy) sobre YARN."""

import argparse
import logging
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("silver_etl")

TIPOS_VALIDOS = ["INGRESO_CAUSA", "ACTUACION", "RESOLUCION", "AUDIENCIA"]


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="ETL Batch Bronze -> Silver Iceberg")
    parser.add_argument("--mode", choices=["full", "incremental"], default="full")
    return parser.parse_args()


def escribir_iceberg(df: DataFrame, tabla: str, mode: str, clave_merge: str) -> None:
    if mode == "full" or not df.sparkSession.catalog.tableExists(tabla):
        (
            df.writeTo(tabla)
            .tableProperty("write.parquet.compression-codec", "snappy")
            .createOrReplace()
        )
    else:
        df.createOrReplaceTempView("tmp_silver_inc")
        df.sparkSession.sql(
            f"""
            MERGE INTO {tabla} AS t
            USING tmp_silver_inc AS s
            ON t.{clave_merge} = s.{clave_merge}
            WHEN MATCHED THEN UPDATE SET *
            WHEN NOT MATCHED THEN INSERT *
            """
        )


def main() -> None:
    args = parse_args()
    spark = SparkSession.builder.appName("Judicial-Silver-ETL").getOrCreate()
    spark.sql("CREATE SCHEMA IF NOT EXISTS iceberg.silver LOCATION 's3a://silver/'")

    bronze_ev = spark.read.parquet("s3a://bronze/eventos_judiciales/")
    total_leidos = bronze_ev.count()

    juzgados = spark.read.parquet("s3a://bronze/csv/catalogo_juzgados/").select(
        F.col("juzgado_id").alias("cat_juzgado_id"),
        F.col("nombre_juzgado").alias("cat_nombre_juzgado"),
        F.col("municipio").alias("cat_municipio"),
        F.col("capacidad_mensual").cast("int").alias("capacidad_mensual"),
    )
    poblacion = spark.read.parquet("s3a://bronze/csv/poblacion_distrito/").select(
        F.upper(F.col("distrito_judicial")).alias("pob_distrito"),
        F.col("poblacion_estimada").cast("long").alias("poblacion_estimada"),
    )
    historicas = spark.read.parquet("s3a://bronze/json/causas_historicas/")

    # Limpieza y normalización de eventos
    ev_limpio = (
        bronze_ev.filter(F.col("evento_id").isNotNull())
        .filter(F.col("causa.id_causa").isNotNull() & (F.trim(F.col("causa.id_causa")) != ""))
        .withColumn("tipo_evento", F.upper(F.col("tipo_evento")))
        .filter(F.col("tipo_evento").isin(TIPOS_VALIDOS))
        .dropDuplicates(["evento_id"])
        .withColumn("event_ts", F.to_timestamp("timestamp"))
        .withColumn("materia_norm", F.upper(F.col("causa.materia")))
        .withColumn("distrito_norm", F.upper(F.col("causa.distrito_judicial")))
        .withColumn("fecha_ingreso", F.to_date("causa.fecha_ingreso"))
        .withColumn("fecha_resolucion", F.to_date("causa.fecha_resolucion"))
        .withColumn("estado_actual", F.upper(F.col("causa.estado_actual")))
        .withColumn(
            "tiempo_tramite_dias",
            F.when(
                F.col("fecha_resolucion").isNotNull() & F.col("fecha_ingreso").isNotNull(),
                F.datediff(F.col("fecha_resolucion"), F.col("fecha_ingreso")),
            ).otherwise(F.lit(None).cast("int")),
        )
    )
    total_validos = ev_limpio.count()
    descartados = total_leidos - total_validos

    # JOIN con catálogo de juzgados y población por distrito
    ev_enriquecido = (
        ev_limpio.join(juzgados, ev_limpio["causa.juzgado_id"] == juzgados["cat_juzgado_id"], "left")
        .join(poblacion, ev_limpio["distrito_norm"] == poblacion["pob_distrito"], "left")
    )

    # 1. Causas (unión con históricas + estado más reciente por id_causa)
    causas_ev = ev_enriquecido.select(
        F.col("causa.id_causa").alias("id_causa"),
        F.col("causa.nro_expediente").alias("nro_expediente"),
        F.col("materia_norm").alias("materia"),
        F.col("distrito_norm").alias("distrito_judicial"),
        F.col("causa.juzgado_id").alias("juzgado_id"),
        F.coalesce(F.col("cat_nombre_juzgado"), F.col("causa.juzgado")).alias("juzgado"),
        F.upper(F.col("causa.tipo_proceso")).alias("tipo_proceso"),
        F.col("fecha_ingreso"),
        F.col("fecha_resolucion"),
        F.col("estado_actual"),
        F.col("tiempo_tramite_dias"),
        F.col("poblacion_estimada"),
        F.col("capacidad_mensual"),
        F.col("event_ts").alias("ultima_actualizacion"),
    )

    causas_hist = (
        historicas.join(juzgados, historicas["juzgado_id"] == juzgados["cat_juzgado_id"], "left")
        .join(poblacion, F.upper(historicas["distrito_judicial"]) == poblacion["pob_distrito"], "left")
        .select(
            F.col("id_causa"),
            F.col("nro_expediente"),
            F.upper(F.col("materia")).alias("materia"),
            F.upper(F.col("distrito_judicial")).alias("distrito_judicial"),
            F.col("juzgado_id"),
            F.coalesce(F.col("cat_nombre_juzgado"), F.col("juzgado")).alias("juzgado"),
            F.upper(F.col("tipo_proceso")).alias("tipo_proceso"),
            F.to_date("fecha_ingreso").alias("fecha_ingreso"),
            F.to_date("fecha_resolucion").alias("fecha_resolucion"),
            F.upper(F.col("estado_actual")).alias("estado_actual"),
            F.datediff(F.to_date("fecha_resolucion"), F.to_date("fecha_ingreso")).alias("tiempo_tramite_dias"),
            F.col("poblacion_estimada"),
            F.col("capacidad_mensual"),
            F.col("_ingest_ts").alias("ultima_actualizacion"),
        )
    )

    w_causa = Window.partitionBy("id_causa").orderBy(F.col("ultima_actualizacion").desc_nulls_last())
    causas_silver = (
        causas_ev.unionByName(causas_hist)
        .withColumn("_rn", F.row_number().over(w_causa))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )
    escribir_iceberg(causas_silver, "iceberg.silver.causas", args.mode, "id_causa")

    # 2. Actuaciones
    actuaciones_silver = ev_enriquecido.filter(F.col("actuacion.id_actuacion").isNotNull()).select(
        F.col("actuacion.id_actuacion").alias("id_actuacion"),
        F.col("evento_id"),
        F.col("causa.id_causa").alias("id_causa"),
        F.col("materia_norm").alias("materia"),
        F.col("distrito_norm").alias("distrito_judicial"),
        F.upper(F.col("actuacion.tipo")).alias("tipo_actuacion"),
        F.col("actuacion.descripcion").alias("descripcion"),
        F.col("actuacion.usuario_responsable").alias("usuario_responsable"),
        F.coalesce(F.col("actuacion.duracion_minutos").cast("int"), F.lit(0)).alias("duracion_minutos"),
        F.col("event_ts").alias("fecha_evento"),
    )
    escribir_iceberg(actuaciones_silver, "iceberg.silver.actuaciones", args.mode, "id_actuacion")

    # 3. Resoluciones
    resoluciones_silver = ev_enriquecido.filter(F.col("tipo_evento") == "RESOLUCION").select(
        F.col("evento_id"),
        F.col("causa.id_causa").alias("id_causa"),
        F.col("materia_norm").alias("materia"),
        F.col("distrito_norm").alias("distrito_judicial"),
        F.col("causa.juzgado_id").alias("juzgado_id"),
        F.coalesce(F.col("cat_nombre_juzgado"), F.col("causa.juzgado")).alias("juzgado"),
        F.upper(F.col("causa.tipo_proceso")).alias("tipo_proceso"),
        F.upper(F.coalesce(F.col("resolucion.tipo_resolucion"), F.lit("NO_ESPECIFICADO"))).alias("tipo_resolucion"),
        F.upper(F.coalesce(F.col("resolucion.resultado"), F.lit("NO_ESPECIFICADO"))).alias("resultado"),
        F.coalesce(F.col("resolucion.plazo_dias").cast("int"), F.col("tiempo_tramite_dias"), F.lit(0)).alias("plazo_dias"),
        F.coalesce(F.col("fecha_resolucion"), F.to_date("event_ts")).alias("fecha_resolucion"),
    )
    escribir_iceberg(resoluciones_silver, "iceberg.silver.resoluciones", args.mode, "evento_id")

    # 4. Audiencias
    audiencias_silver = ev_enriquecido.filter(F.col("tipo_evento") == "AUDIENCIA").select(
        F.col("evento_id"),
        F.col("causa.id_causa").alias("id_causa"),
        F.col("materia_norm").alias("materia"),
        F.col("distrito_norm").alias("distrito_judicial"),
        F.col("causa.juzgado_id").alias("juzgado_id"),
        F.coalesce(F.col("audiencia.suspendida"), F.lit(False)).alias("suspendida"),
        F.upper(F.col("audiencia.motivo_suspension")).alias("motivo_suspension"),
        F.col("event_ts").alias("fecha_audiencia"),
    )
    escribir_iceberg(audiencias_silver, "iceberg.silver.audiencias", args.mode, "evento_id")

    # Métricas de calidad
    calidad_df = spark.createDataFrame(
        [
            (
                total_leidos,
                total_validos,
                descartados,
                causas_silver.count(),
                actuaciones_silver.count(),
                resoluciones_silver.count(),
                audiencias_silver.count(),
            )
        ],
        [
            "bronze_leidos",
            "bronze_validos",
            "bronze_descartados",
            "silver_causas",
            "silver_actuaciones",
            "silver_resoluciones",
            "silver_audiencias",
        ],
    ).withColumn("ejecutado_en", F.current_timestamp())
    calidad_df.write.mode("append").parquet("s3a://silver/_quality/")
    logger.info(
        "Calidad Silver: leidos=%d, validos=%d, descartados=%d",
        total_leidos,
        total_validos,
        descartados,
    )
    spark.stop()


if __name__ == "__main__":
    main()
