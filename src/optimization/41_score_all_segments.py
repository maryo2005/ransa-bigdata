"""41_score_all_segments.py

Aplica el modelo Spark ML ganador sobre los 7,058 tramos del dataset
integrado Gold y genera SCORE_RIESGO y NIVEL_RIESGO por ID_TRAMO.
"""

import argparse
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.ml.classification import RandomForestClassificationModel
from pyspark.ml.functions import vector_to_array


DEFAULT_INPUT = "gs://ransa-big-data-2026-lake/gold/dataset_modelado_final_2026/"
DEFAULT_MODEL = "gs://ransa-big-data-2026-lake/models/final/random_forest_2026/"
DEFAULT_OUTPUT = "gs://ransa-big-data-2026-lake/gold/tramos_riesgo_2026/"


def clasificar_nivel_riesgo(col_score):
    return (
        F.when(col_score >= 0.65, F.lit("ALTO"))
        .when(col_score >= 0.35, F.lit("MEDIO"))
        .otherwise(F.lit("BAJO"))
    )


def main():
    parser = argparse.ArgumentParser(
        description="Genera SCORE_RIESGO para los 7,058 tramos usando el modelo ganador."
    )
    parser.add_argument("--input", default=DEFAULT_INPUT)
    parser.add_argument("--model-path", default=DEFAULT_MODEL)
    parser.add_argument("--output", default=DEFAULT_OUTPUT)
    args = parser.parse_args()

    spark = (
        SparkSession.builder
        .appName("41_score_all_segments_2026")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    df = spark.read.parquet(args.input)
    model = RandomForestClassificationModel.load(args.model_path)

    scored = (
        model.transform(df)
        .withColumn("SCORE_RIESGO", vector_to_array(F.col("probability"))[1])
        .withColumn("NIVEL_RIESGO", clasificar_nivel_riesgo(F.col("SCORE_RIESGO")))
        .withColumn("PREDICCION", F.col("prediction").cast("int"))
    )

    columnas_base = [
        c for c in [
            "ID_TRAMO",
            "RUTA_JOIN",
            "DEPARTAMENTO",
            "LONGITUD_KM",
            "AFECTACION_TRAMO",
            "SPLIT",
        ]
        if c in scored.columns
    ]

    salida = scored.select(
        *columnas_base,
        "SCORE_RIESGO",
        "NIVEL_RIESGO",
        "PREDICCION",
    )

    total = salida.count()
    print(f"TRAMOS PUNTUADOS: {total}")

    (
        salida.write
        .mode("overwrite")
        .option("compression", "snappy")
        .parquet(args.output)
    )
    print("SCORE DE TRAMOS GUARDADO EN:", args.output)
    spark.stop()


if __name__ == "__main__":
    main()
