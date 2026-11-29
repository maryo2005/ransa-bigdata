from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.ml.classification import RandomForestClassificationModel
from pyspark.ml.functions import vector_to_array

DATA_PATH = (
    "gs://ransa-big-data-2026-lake/"
    "gold/dataset_modelado_final_2026/"
)

MODEL_PATH = (
    "gs://ransa-big-data-2026-lake/"
    "models/lorena/random_forest/final_model/"
)

OUTPUT_PATH = (
    "gs://ransa-big-data-2026-lake/"
    "gold/riesgo_tramos_random_forest_2026/"
)

EXPECTED_ROWS = 7058

spark = (
    SparkSession.builder
    .appName("42_score_all_segments_random_forest")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

print("\n" + "=" * 80)
print("SCORING DE RIESGO - RANDOM FOREST DEFINITIVO")
print("=" * 80)

df = spark.read.parquet(DATA_PATH).cache()

n_rows = df.count()
n_ids = df.select("ID_TRAMO").distinct().count()

print("\nREGISTROS:", n_rows)
print("ID_TRAMO UNICOS:", n_ids)

if n_rows != EXPECTED_ROWS:
    raise Exception(
        f"ERROR: se esperaban {EXPECTED_ROWS} registros "
        f"y se encontraron {n_rows}"
    )

if n_ids != EXPECTED_ROWS:
    raise Exception(
        f"ERROR: se esperaban {EXPECTED_ROWS} ID_TRAMO unicos "
        f"y se encontraron {n_ids}"
    )

feature_dims = (
    df.select(
        F.size(
            vector_to_array("features")
        ).alias("N_FEATURES")
    )
    .distinct()
    .collect()
)

print("\nDIMENSIONES FEATURES:")
for r in feature_dims:
    print(r["N_FEATURES"])

print("\nCargando modelo:")
print(MODEL_PATH)

model = RandomForestClassificationModel.load(MODEL_PATH)

print("Modelo cargado correctamente.")
print("Numero de features esperado por RF:", model.numFeatures)

for r in feature_dims:
    if r["N_FEATURES"] != model.numFeatures:
        raise Exception(
            "ERROR: dimension de features incompatible. "
            f"Dataset={r['N_FEATURES']} "
            f"Modelo={model.numFeatures}"
        )

pred = model.transform(df)

scored = (
    pred
    .withColumn(
        "RISK_SCORE",
        vector_to_array(F.col("probability"))[1].cast("double")
    )
    .withColumn(
        "MODEL_PREDICTION",
        F.col("prediction").cast("int")
    )
    .withColumn(
        "MODEL_NAME",
        F.lit("RandomForest")
    )
    .select(
        "ID_TRAMO",
        "RUTA_JOIN",
        "RISK_SCORE",
        "MODEL_PREDICTION",
        "MODEL_NAME",
    )
    .cache()
)

n_scored = scored.count()

null_scores = (
    scored
    .filter(F.col("RISK_SCORE").isNull())
    .count()
)

invalid_scores = (
    scored
    .filter(
        (F.col("RISK_SCORE") < 0.0)
        | (F.col("RISK_SCORE") > 1.0)
    )
    .count()
)

duplicate_ids = (
    scored
    .groupBy("ID_TRAMO")
    .count()
    .filter(F.col("count") > 1)
    .count()
)

stats = scored.agg(
    F.min("RISK_SCORE").alias("MIN_SCORE"),
    F.avg("RISK_SCORE").alias("AVG_SCORE"),
    F.max("RISK_SCORE").alias("MAX_SCORE"),
).first()

print("\n" + "=" * 80)
print("VALIDACION DEL SCORING")
print("=" * 80)

print("Scores generados:", n_scored)
print("Scores nulos:", null_scores)
print("Scores fuera de [0,1]:", invalid_scores)
print("ID_TRAMO duplicados:", duplicate_ids)

print("MIN RISK_SCORE:", stats["MIN_SCORE"])
print("AVG RISK_SCORE:", stats["AVG_SCORE"])
print("MAX RISK_SCORE:", stats["MAX_SCORE"])

if n_scored != EXPECTED_ROWS:
    raise Exception(f"ERROR: scoring incompleto: {n_scored}")

if null_scores != 0:
    raise Exception(f"ERROR: existen {null_scores} scores nulos")

if invalid_scores != 0:
    raise Exception(f"ERROR: existen {invalid_scores} scores fuera de rango")

if duplicate_ids != 0:
    raise Exception(f"ERROR: existen {duplicate_ids} ID_TRAMO duplicados")

print("\nDISTRIBUCION DE PREDICCIONES:")

(
    scored
    .groupBy("MODEL_PREDICTION")
    .count()
    .orderBy("MODEL_PREDICTION")
    .show()
)

print("\nTOP 20 TRAMOS CON MAYOR SCORE:")

(
    scored
    .orderBy(F.col("RISK_SCORE").desc())
    .show(20, truncate=False)
)

print("\nGuardando resultado en:")
print(OUTPUT_PATH)

(
    scored
    .write
    .mode("overwrite")
    .option("compression", "snappy")
    .parquet(OUTPUT_PATH)
)

published = spark.read.parquet(OUTPUT_PATH)
published_count = published.count()

print("\nREGISTROS PUBLICADOS:", published_count)

if published_count != EXPECTED_ROWS:
    raise Exception("ERROR: cantidad publicada incorrecta")

print("\n" + "=" * 80)
print("SCORING COMPLETADO CORRECTAMENTE")
print("=" * 80)

print("Modelo: RandomForest")
print("Tramos puntuados:", n_scored)
print("Salida:", OUTPUT_PATH)

print(
    "\nIMPORTANTE: RISK_SCORE es un score relativo "
    "de riesgo y NO una probabilidad calibrada."
)

spark.stop()
