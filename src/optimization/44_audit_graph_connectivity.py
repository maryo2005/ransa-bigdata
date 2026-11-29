from collections import Counter
from pyspark.sql import SparkSession

PATH = (
    "gs://ransa-big-data-2026-lake/"
    "gold/riesgo_tramos_geoespacial_2026/"
)

PRECISIONS = [6, 5, 4]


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


spark = (
    SparkSession.builder
    .appName("44_audit_graph_connectivity")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

df = spark.read.parquet(PATH).select(
    "ID_TRAMO",
    "LAT_INICIO",
    "LON_INICIO",
    "LAT_FIN",
    "LON_FIN",
)

rows = df.collect()

print("\n" + "=" * 90)
print("AUDITORIA DE CONECTIVIDAD DEL GRAFO VIAL")
print("=" * 90)
print("TRAMOS:", len(rows))

for precision in PRECISIONS:
    uf = UnionFind()
    edges = []
    degree = Counter()
    self_loops = 0

    for r in rows:
        a = (
            round(float(r["LAT_INICIO"]), precision),
            round(float(r["LON_INICIO"]), precision),
        )
        b = (
            round(float(r["LAT_FIN"]), precision),
            round(float(r["LON_FIN"]), precision),
        )

        if a == b:
            self_loops += 1
            continue

        uf.union(a, b)
        degree[a] += 1
        degree[b] += 1
        edges.append((a, b))

    nodes_by_component = Counter()
    for node in uf.parent:
        root = uf.find(node)
        nodes_by_component[root] += 1

    edges_by_component = Counter()
    for a, _ in edges:
        root = uf.find(a)
        edges_by_component[root] += 1

    n_nodes = len(uf.parent)
    n_edges = len(edges)
    n_components = len(nodes_by_component)

    largest_nodes = max(nodes_by_component.values()) if nodes_by_component else 0
    largest_edges = max(edges_by_component.values()) if edges_by_component else 0
    pct_edges_giant = largest_edges / n_edges * 100 if n_edges else 0

    degree_1 = sum(1 for d in degree.values() if d == 1)
    degree_2 = sum(1 for d in degree.values() if d == 2)
    degree_3_plus = sum(1 for d in degree.values() if d >= 3)

    print("\n" + "-" * 90)
    print(f"PRECISION: {precision} DECIMALES")
    print("-" * 90)
    print("Nodos:", n_nodes)
    print("Tramos validos:", n_edges)
    print("Self-loops:", self_loops)
    print("Componentes conexas:", n_components)
    print("Nodos componente principal:", largest_nodes)
    print("Tramos componente principal:", largest_edges)
    print("% tramos en componente principal:", f"{pct_edges_giant:.2f}%")
    print("Nodos grado 1:", degree_1)
    print("Nodos grado 2:", degree_2)
    print("Nodos grado >=3:", degree_3_plus)

spark.stop()
