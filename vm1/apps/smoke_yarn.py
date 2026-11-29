"""Aplicación demostrativa de Spark sobre YARN (smoke test distribuido)."""

import argparse
import logging
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
logger = logging.getLogger("smoke_yarn")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Prueba distribuida Spark sobre YARN")
    parser.add_argument("--rows", type=int, default=100000, help="Filas sintéticas a procesar")
    parser.add_argument(
        "--output",
        default="s3a://bronze/_smoke_yarn/",
        help="Ruta S3A de salida para verificar escritura desde executors",
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    spark = SparkSession.builder.appName("Judicial-Smoke-YARN").getOrCreate()
    sc = spark.sparkContext
    logger.info("ApplicationId YARN: %s", sc.applicationId)
    logger.info("Master: %s | DefaultParallelism: %s", sc.master, sc.defaultParallelism)

    df = (
        spark.range(0, args.rows, numPartitions=12)
        .withColumn("distrito_id", (F.col("id") % 9).cast("int"))
        .groupBy("distrito_id")
        .agg(F.count("*").alias("total_registros"))
    )
    df.write.mode("overwrite").parquet(args.output)
    total = df.agg(F.sum("total_registros")).collect()[0][0]
    logger.info("Registros procesados y escritos en %s: %s", args.output, total)
    spark.stop()


if __name__ == "__main__":
    main()
