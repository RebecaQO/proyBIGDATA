"""Consultas analíticas en Spark SQL sobre capas Silver y Gold."""

import argparse
import logging
import os
from pyspark.sql import SparkSession

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("analisis_sparksql")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Análisis Spark SQL sobre Silver y Gold")
    parser.add_argument(
        "--out",
        default="/opt/evidencias/sparksql_analisis.txt",
        help="Archivo de salida para guardar resultados",
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    spark = SparkSession.builder.appName("Judicial-Analisis-SparkSQL").getOrCreate()

    consultas = [
        (
            "1. Top materias por tiempo promedio de trámite (Silver)",
            """
            SELECT materia,
                   COUNT(*) AS causas_resueltas,
                   ROUND(AVG(tiempo_tramite_dias), 2) AS promedio_dias,
                   MAX(tiempo_tramite_dias) AS max_dias
            FROM iceberg.silver.causas
            WHERE tiempo_tramite_dias IS NOT NULL
            GROUP BY materia
            ORDER BY promedio_dias DESC
            """,
        ),
        (
            "2. Comparación de volumen Silver vs Gold (carga_por_juzgado)",
            """
            SELECT s.total_causas_silver,
                   g.total_ingresadas_gold
            FROM (SELECT COUNT(*) AS total_causas_silver FROM iceberg.silver.causas) s
            CROSS JOIN (SELECT SUM(total_causas_ingresadas) AS total_ingresadas_gold FROM iceberg.gold.carga_por_juzgado) g
            """,
        ),
        (
            "3. Distritos con mayor tasa de suspensión de audiencias (Gold)",
            """
            SELECT distrito,
                   SUM(total_audiencias) AS audiencias,
                   SUM(audiencias_suspendidas) AS suspendidas,
                   ROUND(SUM(audiencias_suspendidas) * 1.0 / NULLIF(SUM(total_audiencias), 0), 4) AS tasa_suspension
            FROM iceberg.gold.audiencias_y_suspensiones
            GROUP BY distrito
            ORDER BY tasa_suspension DESC
            """,
        ),
        (
            "4. Resumen de calidad de datos (Silver _quality)",
            """
            SELECT * FROM parquet.`s3a://silver/_quality/`
            ORDER BY ejecutado_en DESC
            LIMIT 5
            """,
        ),
    ]

    os.makedirs(os.path.dirname(args.out), exist_ok=True)
    with open(args.out, "w", encoding="utf-8") as f:
        for titulo, sql in consultas:
            logger.info("Ejecutando: %s", titulo)
            df = spark.sql(sql)
            texto = df._jdf.showString(20, 40, False)  # type: ignore[attr-defined]
            bloque = f"\n=== {titulo} ===\n{texto}\n"
            print(bloque)
            f.write(bloque)

    logger.info("Resultados Spark SQL guardados en %s", args.out)
    spark.stop()


if __name__ == "__main__":
    main()
