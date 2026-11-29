"""42_build_route_graph.py

Construye la representación tabular de aristas/corredores viales a partir
de los tramos puntuados y el maestro geoespacial para el optimizador de rutas.
"""

import argparse
from pyspark.sql import SparkSession
from pyspark.sql import functions as F


DEFAULT_SCORES = "gs://ransa-big-data-2026-lake/gold/tramos_riesgo_2026/"
DEFAULT_MASTER = "gs://ransa-big-data-2026-lake/gold/master_tramos_2024/"
DEFAULT_OUTPUT = "gs://ransa-big-data-2026-lake/gold/grafo_rutas_2026/"


def main():
    parser = argparse.ArgumentParser(
        description="Construye tabla de aristas/rutas para el optimizador logístico."
    )
    parser.add_argument("--scores", default=DEFAULT_SCORES)
    parser.add_argument("--master", default=DEFAULT_MASTER)
    parser.add_argument("--output", default=DEFAULT_OUTPUT)
    args = parser.parse_args()

    spark = (
        SparkSession.builder
        .appName("42_build_route_graph_2026")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    scores = spark.read.parquet(args.scores)
    master = spark.read.parquet(args.master)

    cols_master = [
        c for c in ["ID_TRAMO", "DEPARTAMENTO", "LONGITUD_KM", "TRAYECTORIA"]
        if c in master.columns and c not in scores.columns or c == "ID_TRAMO"
    ]
    grafo = scores.join(master.select(*cols_master), on="ID_TRAMO", how="inner")

    resumen_corredores = (
        grafo.groupBy("RUTA_JOIN")
        .agg(
            F.count("*").alias("NUM_TRAMOS"),
            F.sum(F.coalesce(F.col("LONGITUD_KM"), F.lit(0.0))).alias("DISTANCIA_KM"),
            F.avg("SCORE_RIESGO").alias("RIESGO_PROMEDIO"),
            F.max("SCORE_RIESGO").alias("RIESGO_MAXIMO"),
            F.sum(F.when(F.col("NIVEL_RIESGO") == "ALTO", 1).otherwise(0)).alias("TRAMOS_ALTO_RIESGO"),
        )
    )

    (
        resumen_corredores.write
        .mode("overwrite")
        .option("compression", "snappy")
        .parquet(args.output)
    )
    print("GRAFO / CORREDORES GENERADO EN:", args.output)
    spark.stop()


if __name__ == "__main__":
    main()
