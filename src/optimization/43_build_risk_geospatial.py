from pyspark.sql import SparkSession
from pyspark.sql import functions as F

RISK_PATH = (
    "gs://ransa-big-data-2026-lake/"
    "gold/riesgo_tramos_random_forest_2026/"
)

GEO_PATH = (
    "gs://ransa-big-data-2026-lake/"
    "gold/dataset_integrado_tramos_2026/"
)

OUTPUT_PATH = (
    "gs://ransa-big-data-2026-lake/"
    "gold/riesgo_tramos_geoespacial_2026/"
)

EXPECTED_ROWS = 7058

spark = (
    SparkSession.builder
    .appName("43_build_risk_geospatial")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

print("\n" + "=" * 80)
print("INTEGRACION SCORE DE RIESGO + GEOMETRIA")
print("=" * 80)

risk = spark.read.parquet(RISK_PATH).alias("r")
geo = spark.read.parquet(GEO_PATH).alias("g")

print("\nRIESGO:", risk.count())
print("GEOMETRIA:", geo.count())

geo_base = geo.select(
    "ID_TRAMO",
    "RUTA_JOIN",
    "CODIGO_RUTA",
    "DEPARTAMENTO",
    "TRAYECTORIA",
    "INICIO_KM",
    "FIN_KM",
    "LONGITUD_KM",
    "SUPERFICIE",
    "ESTADO",
    "CLASIFICACION_EJE",
    "JERARQUIA",
    "NRO_CARRILES",
    "GEOMETRIA_WKT",
    "LAT_INICIO",
    "LON_INICIO",
    "LAT_FIN",
    "LON_FIN",
)

result = (
    geo_base.alias("g")
    .join(
        risk.alias("r"),
        F.col("g.ID_TRAMO") == F.col("r.ID_TRAMO"),
        "inner",
    )
    .select(
        F.col("g.ID_TRAMO").alias("ID_TRAMO"),
        F.col("g.RUTA_JOIN").alias("RUTA_JOIN"),
        F.col("g.CODIGO_RUTA").alias("CODIGO_RUTA"),
        F.col("g.DEPARTAMENTO").alias("DEPARTAMENTO"),
        F.col("g.TRAYECTORIA").alias("TRAYECTORIA"),
        F.col("g.INICIO_KM").alias("INICIO_KM"),
        F.col("g.FIN_KM").alias("FIN_KM"),
        F.col("g.LONGITUD_KM").alias("LONGITUD_KM"),
        F.col("g.SUPERFICIE").alias("SUPERFICIE"),
        F.col("g.ESTADO").alias("ESTADO"),
        F.col("g.CLASIFICACION_EJE").alias("CLASIFICACION_EJE"),
        F.col("g.JERARQUIA").alias("JERARQUIA"),
        F.col("g.NRO_CARRILES").alias("NRO_CARRILES"),
        F.col("g.GEOMETRIA_WKT").alias("GEOMETRIA_WKT"),
        F.col("g.LAT_INICIO").alias("LAT_INICIO"),
        F.col("g.LON_INICIO").alias("LON_INICIO"),
        F.col("g.LAT_FIN").alias("LAT_FIN"),
        F.col("g.LON_FIN").alias("LON_FIN"),
        F.col("r.RISK_SCORE").alias("RISK_SCORE"),
        F.col("r.MODEL_PREDICTION").alias("MODEL_PREDICTION"),
        F.col("r.MODEL_NAME").alias("MODEL_NAME"),
    )
    .cache()
)

n_rows = result.count()
n_ids = result.select("ID_TRAMO").distinct().count()
null_geometry = result.filter(F.col("GEOMETRIA_WKT").isNull()).count()
null_coords = result.filter(
    F.col("LAT_INICIO").isNull()
    | F.col("LON_INICIO").isNull()
    | F.col("LAT_FIN").isNull()
    | F.col("LON_FIN").isNull()
).count()
null_length = result.filter(F.col("LONGITUD_KM").isNull()).count()
invalid_length = result.filter(F.col("LONGITUD_KM") <= 0).count()
null_score = result.filter(F.col("RISK_SCORE").isNull()).count()

print("\n" + "=" * 80)
print("VALIDACION")
print("=" * 80)
print("Registros:", n_rows)
print("ID_TRAMO unicos:", n_ids)
print("Geometrias nulas:", null_geometry)
print("Coordenadas incompletas:", null_coords)
print("Longitudes nulas:", null_length)
print("Longitudes <= 0:", invalid_length)
print("Scores nulos:", null_score)

if n_rows != EXPECTED_ROWS:
    raise Exception(f"ERROR: esperado={EXPECTED_ROWS}, obtenido={n_rows}")
if n_ids != EXPECTED_ROWS:
    raise Exception(f"ERROR: ID_TRAMO unicos={n_ids}")
if null_geometry != 0:
    raise Exception(f"ERROR: geometrias nulas={null_geometry}")
if null_score != 0:
    raise Exception(f"ERROR: scores nulos={null_score}")

result.select("LONGITUD_KM", "RISK_SCORE").summary().show()

print("\nTOP 10 TRAMOS DE MAYOR RIESGO:")
(
    result
    .select(
        "ID_TRAMO",
        "RUTA_JOIN",
        "DEPARTAMENTO",
        "LONGITUD_KM",
        "RISK_SCORE",
    )
    .orderBy(F.col("RISK_SCORE").desc())
    .show(10, truncate=False)
)

(
    result
    .write
    .mode("overwrite")
    .option("compression", "snappy")
    .parquet(OUTPUT_PATH)
)

published_count = spark.read.parquet(OUTPUT_PATH).count()
print("\nREGISTROS PUBLICADOS:", published_count)

if published_count != EXPECTED_ROWS:
    raise Exception("ERROR: publicacion incompleta")

print("\n" + "=" * 80)
print("GOLD GEOESPACIAL GENERADO CORRECTAMENTE")
print("=" * 80)
print("Salida:", OUTPUT_PATH)

spark.stop()
