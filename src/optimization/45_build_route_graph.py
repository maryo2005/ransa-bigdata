from collections import Counter
from pyspark.sql import SparkSession
from pyspark.sql.types import (
    StructType,
    StructField,
    LongType,
    StringType,
    DoubleType,
)

PATH = (
    "gs://ransa-big-data-2026-lake/"
    "gold/riesgo_tramos_geoespacial_2026/"
)

EDGES_OUTPUT = (
    "gs://ransa-big-data-2026-lake/"
    "gold/route_graph_edges_2026/"
)

NODES_OUTPUT = (
    "gs://ransa-big-data-2026-lake/"
    "gold/route_graph_nodes_2026/"
)

PRECISION = 5


class UnionFind:
    def __init__(self):
        self.parent = {}
        self.rank = {}

    def add(self, x):
        if x not in self.parent:
            self.parent[x] = x
            self.rank[x] = 0

    def find(self, x):
        if self.parent[x] != x:
            self.parent[x] = self.find(self.parent[x])
        return self.parent[x]

    def union(self, a, b):
        self.add(a)
        self.add(b)

        ra = self.find(a)
        rb = self.find(b)

        if ra == rb:
            return

        if self.rank[ra] < self.rank[rb]:
            self.parent[ra] = rb
        elif self.rank[ra] > self.rank[rb]:
            self.parent[rb] = ra
        else:
            self.parent[rb] = ra
            self.rank[ra] += 1


def make_node(lat, lon):
    lat_r = round(float(lat), PRECISION)
    lon_r = round(float(lon), PRECISION)
    node_id = f"{lat_r:.5f},{lon_r:.5f}"
    return node_id, lat_r, lon_r


spark = (
    SparkSession.builder
    .appName("45_build_route_graph")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

print("\n" + "=" * 80)
print("CONSTRUCCION DEL GRAFO VIAL")
print("=" * 80)

df = (
    spark.read
    .parquet(PATH)
    .select(
        "ID_TRAMO",
        "RUTA_JOIN",
        "DEPARTAMENTO",
        "LONGITUD_KM",
        "RISK_SCORE",
        "LAT_INICIO",
        "LON_INICIO",
        "LAT_FIN",
        "LON_FIN",
        "GEOMETRIA_WKT",
    )
)

rows = df.collect()

print("\nTramos originales:", len(rows))
print("Precision de snap:", PRECISION)

uf = UnionFind()
prepared = []
self_loops = 0

for r in rows:
    node_u, lat_u, lon_u = make_node(r["LAT_INICIO"], r["LON_INICIO"])
    node_v, lat_v, lon_v = make_node(r["LAT_FIN"], r["LON_FIN"])

    if node_u == node_v:
        self_loops += 1
        continue

    uf.union(node_u, node_v)

    prepared.append(
        {
            "row": r,
            "node_u": node_u,
            "node_v": node_v,
            "lat_u": lat_u,
            "lon_u": lon_u,
            "lat_v": lat_v,
            "lon_v": lon_v,
        }
    )

edges_by_component = Counter()

for x in prepared:
    root = uf.find(x["node_u"])
    edges_by_component[root] += 1

giant_root, giant_edges_count = edges_by_component.most_common(1)[0]

print("\nSelf-loops descartados:", self_loops)
print("Componentes:", len(edges_by_component))
print("Tramos componente principal:", giant_edges_count)

pct_giant = giant_edges_count / len(prepared) * 100
print("% tramos componente principal:", f"{pct_giant:.2f}%")

edge_records = []
node_map = {}

for x in prepared:
    if uf.find(x["node_u"]) != giant_root:
        continue

    r = x["row"]

    length = float(r["LONGITUD_KM"])
    risk = float(r["RISK_SCORE"])

    risk_exposure = length * risk
    cost_distance = length
    cost_balanced = length * (1.0 + risk)
    cost_risk_priority = length * (1.0 + 3.0 * risk)

    edge_records.append(
        (
            int(r["ID_TRAMO"]),
            x["node_u"],
            x["node_v"],
            r["RUTA_JOIN"],
            r["DEPARTAMENTO"],
            length,
            risk,
            risk_exposure,
            cost_distance,
            cost_balanced,
            cost_risk_priority,
            r["GEOMETRIA_WKT"],
        )
    )

    node_map[x["node_u"]] = (x["lat_u"], x["lon_u"])
    node_map[x["node_v"]] = (x["lat_v"], x["lon_v"])

edge_schema = StructType(
    [
        StructField("ID_TRAMO", LongType(), False),
        StructField("NODE_U", StringType(), False),
        StructField("NODE_V", StringType(), False),
        StructField("RUTA_JOIN", StringType(), True),
        StructField("DEPARTAMENTO", StringType(), True),
        StructField("LONGITUD_KM", DoubleType(), False),
        StructField("RISK_SCORE", DoubleType(), False),
        StructField("RISK_EXPOSURE", DoubleType(), False),
        StructField("COST_DISTANCE", DoubleType(), False),
        StructField("COST_BALANCED", DoubleType(), False),
        StructField("COST_RISK_PRIORITY", DoubleType(), False),
        StructField("GEOMETRIA_WKT", StringType(), False),
    ]
)

edges_df = spark.createDataFrame(edge_records, schema=edge_schema)

node_records = [
    (node_id, float(coords[0]), float(coords[1]))
    for node_id, coords in node_map.items()
]

node_schema = StructType(
    [
        StructField("NODE_ID", StringType(), False),
        StructField("LAT", DoubleType(), False),
        StructField("LON", DoubleType(), False),
    ]
)

nodes_df = spark.createDataFrame(node_records, schema=node_schema)

n_edges = edges_df.count()
n_nodes = nodes_df.count()

invalid_edges = (
    edges_df.filter(
        (edges_df.LONGITUD_KM <= 0)
        | (edges_df.RISK_SCORE < 0)
        | (edges_df.RISK_SCORE > 1)
    ).count()
)

print("\n" + "=" * 80)
print("VALIDACION DEL GRAFO")
print("=" * 80)
print("Nodos:", n_nodes)
print("Aristas:", n_edges)
print("Aristas invalidas:", invalid_edges)

if invalid_edges != 0:
    raise Exception(f"ERROR: {invalid_edges} aristas invalidas")

if n_edges < 5000:
    raise Exception("ERROR: componente principal demasiado pequeña")

edges_df.select(
    "LONGITUD_KM",
    "RISK_SCORE",
    "RISK_EXPOSURE",
    "COST_BALANCED",
    "COST_RISK_PRIORITY",
).summary().show()

(
    edges_df.write
    .mode("overwrite")
    .option("compression", "snappy")
    .parquet(EDGES_OUTPUT)
)

(
    nodes_df.write
    .mode("overwrite")
    .option("compression", "snappy")
    .parquet(NODES_OUTPUT)
)

published_edges = spark.read.parquet(EDGES_OUTPUT).count()
published_nodes = spark.read.parquet(NODES_OUTPUT).count()

print("\nAristas publicadas:", published_edges)
print("Nodos publicados:", published_nodes)

if published_edges != n_edges:
    raise Exception("ERROR publicando aristas")

if published_nodes != n_nodes:
    raise Exception("ERROR publicando nodos")

print("\n" + "=" * 80)
print("GRAFO VIAL GENERADO CORRECTAMENTE")
print("=" * 80)
print("Aristas:", EDGES_OUTPUT)
print("Nodos:", NODES_OUTPUT)

print(
    "\nSupuesto: los tramos se consideran bidireccionales porque "
    "el dataset no contiene restricciones explicitas de sentido vial."
)

spark.stop()
