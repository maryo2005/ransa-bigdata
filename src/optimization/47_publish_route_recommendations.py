import heapq
from collections import defaultdict

from pyspark.sql import SparkSession
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    LongType,
    IntegerType,
    DoubleType,
)

EDGES_PATH = (
    "gs://ransa-big-data-2026-lake/"
    "gold/route_graph_edges_2026/"
)

DETAIL_OUTPUT = (
    "gs://ransa-big-data-2026-lake/"
    "gold/rutas_recomendadas_demo_2026/"
)

SUMMARY_OUTPUT = (
    "gs://ransa-big-data-2026-lake/"
    "gold/rutas_recomendadas_resumen_2026/"
)

SOURCE = "-14.29199,-71.21986"
TARGET = "-15.14159,-74.98068"

spark = (
    SparkSession.builder
    .appName("47_publish_route_recommendations")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

rows = (
    spark.read
    .parquet(EDGES_PATH)
    .select(
        "ID_TRAMO",
        "NODE_U",
        "NODE_V",
        "RUTA_JOIN",
        "DEPARTAMENTO",
        "LONGITUD_KM",
        "RISK_SCORE",
        "RISK_EXPOSURE",
        "COST_DISTANCE",
        "COST_BALANCED",
        "COST_RISK_PRIORITY",
        "GEOMETRIA_WKT",
    )
    .collect()
)

graph = defaultdict(list)
edge_info = {}

for r in rows:
    edge = {
        "id": int(r["ID_TRAMO"]),
        "u": r["NODE_U"],
        "v": r["NODE_V"],
        "ruta": r["RUTA_JOIN"],
        "departamento": r["DEPARTAMENTO"],
        "length": float(r["LONGITUD_KM"]),
        "risk": float(r["RISK_SCORE"]),
        "exposure": float(r["RISK_EXPOSURE"]),
        "distance_cost": float(r["COST_DISTANCE"]),
        "balanced_cost": float(r["COST_BALANCED"]),
        "risk_cost": float(r["COST_RISK_PRIORITY"]),
        "wkt": r["GEOMETRIA_WKT"],
    }

    edge_info[edge["id"]] = edge
    graph[edge["u"]].append((edge["v"], edge))
    graph[edge["v"]].append((edge["u"], edge))


def dijkstra(source, target, cost_field):
    dist = {source: 0.0}
    previous = {}
    queue = [(0.0, source)]

    while queue:
        current_cost, u = heapq.heappop(queue)

        if u == target:
            break

        if current_cost != dist.get(u):
            continue

        for v, edge in graph[u]:
            new_cost = current_cost + edge[cost_field]

            if new_cost < dist.get(v, float("inf")):
                dist[v] = new_cost
                previous[v] = (u, edge["id"])
                heapq.heappush(queue, (new_cost, v))

    if target not in dist:
        raise Exception(f"No existe ruta entre {source} y {target}")

    path = []
    current = target

    while current != source:
        previous_node, edge_id = previous[current]
        path.append((edge_id, previous_node, current))
        current = previous_node

    path.reverse()
    return path


scenarios = [
    ("SHORTEST", "distance_cost"),
    ("BALANCED", "balanced_cost"),
    ("RISK_PRIORITY", "risk_cost"),
]

paths = {
    scenario: dijkstra(SOURCE, TARGET, cost_field)
    for scenario, cost_field in scenarios
}


def calculate_metrics(path):
    total_distance = 0.0
    total_exposure = 0.0

    for edge_id, _, _ in path:
        e = edge_info[edge_id]
        total_distance += e["length"]
        total_exposure += e["exposure"]

    weighted_risk = (
        total_exposure / total_distance
        if total_distance > 0
        else 0.0
    )

    return {
        "distance": total_distance,
        "exposure": total_exposure,
        "weighted_risk": weighted_risk,
        "segments": len(path),
    }


metrics = {
    scenario: calculate_metrics(path)
    for scenario, path in paths.items()
}

baseline = metrics["SHORTEST"]

detail_records = []

for scenario, _ in scenarios:
    path = paths[scenario]

    for sequence, (edge_id, node_from, node_to) in enumerate(path, start=1):
        e = edge_info[edge_id]

        detail_records.append(
            (
                scenario,
                sequence,
                int(edge_id),
                node_from,
                node_to,
                e["ruta"],
                e["departamento"],
                e["length"],
                e["risk"],
                e["exposure"],
                e["wkt"],
            )
        )

detail_schema = StructType(
    [
        StructField("SCENARIO", StringType(), False),
        StructField("SEQUENCE", IntegerType(), False),
        StructField("ID_TRAMO", LongType(), False),
        StructField("NODE_FROM", StringType(), False),
        StructField("NODE_TO", StringType(), False),
        StructField("RUTA_JOIN", StringType(), True),
        StructField("DEPARTAMENTO", StringType(), True),
        StructField("LONGITUD_KM", DoubleType(), False),
        StructField("RISK_SCORE", DoubleType(), False),
        StructField("RISK_EXPOSURE", DoubleType(), False),
        StructField("GEOMETRIA_WKT", StringType(), False),
    ]
)

detail_df = spark.createDataFrame(detail_records, detail_schema)

summary_records = []

for scenario, cost_field in scenarios:
    m = metrics[scenario]

    distance_increase = (
        (m["distance"] - baseline["distance"])
        / baseline["distance"]
        * 100
    )

    exposure_reduction = (
        (baseline["exposure"] - m["exposure"])
        / baseline["exposure"]
        * 100
    )

    recommended = 1 if scenario == "BALANCED" else 0

    summary_records.append(
        (
            scenario,
            SOURCE,
            TARGET,
            cost_field,
            m["distance"],
            m["exposure"],
            m["weighted_risk"],
            m["segments"],
            distance_increase,
            exposure_reduction,
            recommended,
        )
    )

summary_schema = StructType(
    [
        StructField("SCENARIO", StringType(), False),
        StructField("ORIGIN_NODE", StringType(), False),
        StructField("DESTINATION_NODE", StringType(), False),
        StructField("COST_FIELD", StringType(), False),
        StructField("TOTAL_DISTANCE_KM", DoubleType(), False),
        StructField("TOTAL_RISK_EXPOSURE", DoubleType(), False),
        StructField("WEIGHTED_RISK_SCORE", DoubleType(), False),
        StructField("N_SEGMENTS", IntegerType(), False),
        StructField("DISTANCE_INCREASE_PCT", DoubleType(), False),
        StructField("EXPOSURE_REDUCTION_PCT", DoubleType(), False),
        StructField("IS_RECOMMENDED", IntegerType(), False),
    ]
)

summary_df = spark.createDataFrame(summary_records, summary_schema)

print("\n" + "=" * 90)
print("COMPARACION FINAL DE RUTAS")
print("=" * 90)

summary_df.orderBy("SCENARIO").show(truncate=False)

for scenario in ["SHORTEST", "BALANCED", "RISK_PRIORITY"]:
    m = metrics[scenario]

    print(f"\n{scenario}")
    print("Distancia:", f'{m["distance"]:.2f} km')
    print("Exposicion:", f'{m["exposure"]:.4f}')
    print("Riesgo ponderado:", f'{m["weighted_risk"]:.4f}')
    print("Tramos:", m["segments"])

balanced = metrics["BALANCED"]

reduction = (
    (baseline["exposure"] - balanced["exposure"])
    / baseline["exposure"]
    * 100
)

increase = (
    (balanced["distance"] - baseline["distance"])
    / baseline["distance"]
    * 100
)

print("\n" + "=" * 90)
print("RESULTADO DE LA RECOMENDACION")
print("=" * 90)
print("Reduccion de exposicion:", f"{reduction:.2f}%")
print("Incremento de distancia:", f"{increase:.2f}%")

if reduction <= 0:
    raise Exception("ERROR: la ruta balanceada no reduce exposicion")

(
    detail_df.write
    .mode("overwrite")
    .option("compression", "snappy")
    .parquet(DETAIL_OUTPUT)
)

(
    summary_df.write
    .mode("overwrite")
    .option("compression", "snappy")
    .parquet(SUMMARY_OUTPUT)
)

published_detail = spark.read.parquet(DETAIL_OUTPUT).count()
published_summary = spark.read.parquet(SUMMARY_OUTPUT).count()

print("\nRegistros detalle:", published_detail)
print("Registros resumen:", published_summary)

if published_summary != 3:
    raise Exception("ERROR: deben existir 3 escenarios")

print("\n" + "=" * 90)
print("RUTAS PUBLICADAS CORRECTAMENTE")
print("=" * 90)
print("Detalle:", DETAIL_OUTPUT)
print("Resumen:", SUMMARY_OUTPUT)

spark.stop()
