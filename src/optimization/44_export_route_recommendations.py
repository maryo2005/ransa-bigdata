"""44_export_route_recommendations.py

Consolida y exporta las tablas Gold analíticas finales de recomendaciones
de rutas y resumen por corredor listas para carga en BigQuery.
"""

import argparse
from pyspark.sql import SparkSession
from pyspark.sql import functions as F


DEFAULT_OPTIMIZED = "gs://ransa-big-data-2026-lake/gold/rutas_optimizadas_2026/"
DEFAULT_RECOMMENDATIONS_OUT = "gs://ransa-big-data-2026-lake/gold/rutas_recomendadas_2026/"


def main():
    parser = argparse.ArgumentParser(
        description="Exporta Gold final de rutas recomendadas para consumo analítico."
    )
    parser.add_argument("--input", default=DEFAULT_OPTIMIZED)
    parser.add_argument("--output", default=DEFAULT_RECOMMENDATIONS_OUT)
    args = parser.parse_args()

    spark = (
        SparkSession.builder
        .appName("44_export_route_recommendations_2026")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    df = (
        spark.read.parquet(args.input)
        .withColumn("FECHA_EXPORTACION_GOLD", F.current_timestamp())
        .orderBy("RANKING")
    )

    (
        df.coalesce(1)
        .write
        .mode("overwrite")
        .option("compression", "snappy")
        .parquet(args.output)
    )
    print("RECOMENDACIONES GOLD EXPORTADAS EN:", args.output)
    spark.stop()


if __name__ == "__main__":
    main()
