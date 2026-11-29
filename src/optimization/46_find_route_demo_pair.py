import heapq
from collections import defaultdict
from pyspark.sql import SparkSession

EDGES_PATH = (
    "gs://ransa-big-data-2026-lake/"
    "gold/route_graph_edges_2026/"
)

spark = (
    SparkSession.builder
    .appName("46_find_route_demo_pair")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

df = (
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
    )
)

rows = df.collect()

graph = defaultdict(list)
degree = defaultdict(int)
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
    }

    edge_info[edge["id"]] = edge
    graph[edge["u"]].append((edge["v"], edge))
    graph[edge["v"]].append((edge["u"], edge))
    degree[edge["u"]] += 1
    degree[edge["v"]] += 1

print("\n" + "=" * 90)
print("BUSQUEDA DE PAR ORIGEN-DESTINO PARA DEMOSTRACION")
print("=" * 90)
print("Nodos:", len(graph))
print("Aristas:", len(rows))


def dijkstra(source, cost_field):
    dist = {source: 0.0}
    previous = {}
    queue = [(0.0, source)]

    while queue:
        current_cost, u = heapq.heappop(queue)

        if current_cost != dist.get(u):
            continue

        for v, edge in graph[u]:
            new_cost = current_cost + edge[cost_field]

            if new_cost < dist.get(v, float("inf")):
                dist[v] = new_cost
                previous[v] = (u, edge["id"])
                heapq.heappush(queue, (new_cost, v))

    return dist, previous


def reconstruct_path(source, target, previous):
    if source == target:
        return []

    if target not in previous:
        return None

    path = []
    current = target

    while current != source:
        prev_node, edge_id = previous[current]
        path.append(edge_id)
        current = prev_node

    path.reverse()
    return path


def path_metrics(path):
    if path is None:
        return None

    distance = 0.0
    exposure = 0.0

    for edge_id in path:
        e = edge_info[edge_id]
        distance += e["length"]
        exposure += e["exposure"]

    weighted_risk = exposure / distance if distance > 0 else 0

    return {
        "distance": distance,
        "exposure": exposure,
        "weighted_risk": weighted_risk,
        "segments": len(path),
    }


junctions = sorted(
    [
        node
        for node, d in degree.items()
        if d >= 3
    ]
)

print("Nodos de interseccion (grado >= 3):", len(junctions))

candidates = []

for i, source in enumerate(junctions):
    dist_distance, prev_distance = dijkstra(source, "distance_cost")
    _, prev_risk = dijkstra(source, "risk_cost")

    for target in junctions[i + 1:]:
        if target not in dist_distance:
            continue

        path_distance = reconstruct_path(source, target, prev_distance)
        path_risk = reconstruct_path(source, target, prev_risk)

        if not path_distance or not path_risk:
            continue

        if path_distance == path_risk:
            continue

        m_distance = path_metrics(path_distance)
        m_risk = path_metrics(path_risk)

        if m_distance["distance"] < 30:
            continue

        if m_distance["exposure"] <= 0:
            continue

        risk_reduction_pct = (
            (m_distance["exposure"] - m_risk["exposure"])
            / m_distance["exposure"]
            * 100
        )

        distance_increase_pct = (
            (m_risk["distance"] - m_distance["distance"])
            / m_distance["distance"]
            * 100
        )

        if risk_reduction_pct <= 0:
            continue

        if distance_increase_pct > 50:
            continue

        demo_score = risk_reduction_pct - 0.5 * distance_increase_pct

        candidates.append(
            {
                "source": source,
                "target": target,
                "path_distance": path_distance,
                "path_risk": path_risk,
                "distance_short": m_distance["distance"],
                "distance_risk": m_risk["distance"],
                "exposure_short": m_distance["exposure"],
                "exposure_risk": m_risk["exposure"],
                "risk_reduction_pct": risk_reduction_pct,
                "distance_increase_pct": distance_increase_pct,
                "demo_score": demo_score,
            }
        )

candidates.sort(key=lambda x: x["demo_score"], reverse=True)

print("\nPares con alternativas encontradas:", len(candidates))

if not candidates:
    raise Exception("No se encontraron pares adecuados con rutas alternativas.")

print("\n" + "=" * 90)
print("TOP 10 CASOS")
print("=" * 90)

for n, c in enumerate(candidates[:10], start=1):
    print(f"\nCASO {n}")
    print("Origen:", c["source"])
    print("Destino:", c["target"])
    print("Distancia ruta corta:", f'{c["distance_short"]:.2f} km')
    print("Distancia ruta riesgo:", f'{c["distance_risk"]:.2f} km')
    print("Incremento distancia:", f'{c["distance_increase_pct"]:.2f}%')
    print("Exposicion ruta corta:", f'{c["exposure_short"]:.4f}')
    print("Exposicion ruta riesgo:", f'{c["exposure_risk"]:.4f}')
    print("Reduccion exposicion:", f'{c["risk_reduction_pct"]:.2f}%')
    print("Score demostracion:", f'{c["demo_score"]:.2f}')

best = candidates[0]
source = best["source"]
target = best["target"]

_, prev_balanced = dijkstra(source, "balanced_cost")
path_balanced = reconstruct_path(source, target, prev_balanced)
metrics_balanced = path_metrics(path_balanced)

print("\n" + "=" * 90)
print("CASO RECOMENDADO PARA LA DEMOSTRACION")
print("=" * 90)
print("ORIGEN:", source)
print("DESTINO:", target)

print("\nRUTA MAS CORTA")
print("Distancia:", f'{best["distance_short"]:.2f} km')
print("Exposicion:", f'{best["exposure_short"]:.4f}')
print("Tramos:", len(best["path_distance"]))

print("\nRUTA BALANCEADA")
print("Distancia:", f'{metrics_balanced["distance"]:.2f} km')
print("Exposicion:", f'{metrics_balanced["exposure"]:.4f}')
print("Tramos:", metrics_balanced["segments"])

print("\nRUTA PRIORIDAD RIESGO")
print("Distancia:", f'{best["distance_risk"]:.2f} km')
print("Exposicion:", f'{best["exposure_risk"]:.4f}')
print("Tramos:", len(best["path_risk"]))

print(
    "\nREDUCCION DE EXPOSICION:",
    f'{best["risk_reduction_pct"]:.2f}%'
)
print(
    "INCREMENTO DE DISTANCIA:",
    f'{best["distance_increase_pct"]:.2f}%'
)

print("\nIDs TRAMOS - RUTA CORTA:")
print(best["path_distance"])

print("\nIDs TRAMOS - RUTA BALANCEADA:")
print(path_balanced)

print("\nIDs TRAMOS - PRIORIDAD RIESGO:")
print(best["path_risk"])

spark.stop()
