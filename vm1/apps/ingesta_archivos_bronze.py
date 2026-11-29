"""Ingesta batch sobre YARN desde HDFS /landing hacia Bronze en MinIO."""

import argparse
import logging
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("ingesta_archivos_bronze")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Ingesta CSV/JSON desde HDFS a Bronze MinIO")
    parser.add_argument("--hdfs-landing", default="/landing", help="Ruta base en HDFS")
    parser.add_argument("--bronze-base", default="s3a://bronze", help="Bucket Bronze en MinIO")
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    spark = SparkSession.builder.appName("Judicial-Ingesta-Archivos-Bronze").getOrCreate()

    juzgados_df = (
        spark.read.option("header", "true")
        .option("inferSchema", "true")
        .csv(f"{args.hdfs_landing}/csv/catalogo_juzgados.csv")
        .withColumn("_ingest_ts", F.current_timestamp())
        .withColumn("_source_file", F.input_file_name())
    )
    juzgados_df.write.mode("overwrite").parquet(f"{args.bronze_base}/csv/catalogo_juzgados/")
    logger.info("Catalogo de juzgados escrito en Bronze: %d filas", juzgados_df.count())

    poblacion_df = (
        spark.read.option("header", "true")
        .option("inferSchema", "true")
        .csv(f"{args.hdfs_landing}/csv/poblacion_distrito.csv")
        .withColumn("_ingest_ts", F.current_timestamp())
        .withColumn("_source_file", F.input_file_name())
    )
    poblacion_df.write.mode("overwrite").parquet(f"{args.bronze_base}/csv/poblacion_distrito/")
    logger.info("Población por distrito escrita en Bronze: %d filas", poblacion_df.count())

    hist_df = (
        spark.read.json(f"{args.hdfs_landing}/json/causas_historicas.jsonl")
        .withColumn("_ingest_ts", F.current_timestamp())
        .withColumn("_source_file", F.input_file_name())
    )
    hist_df.write.mode("overwrite").parquet(f"{args.bronze_base}/json/causas_historicas/")
    logger.info("Causas históricas escritas en Bronze: %d filas", hist_df.count())

    spark.stop()


if __name__ == "__main__":
    main()
