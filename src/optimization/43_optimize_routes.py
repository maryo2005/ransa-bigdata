"""43_optimize_routes.py

Calcula el costo compuesto multiobjetivo combinando distancia normalizada
y riesgo estimado:
    costo = alpha * distancia_norm + beta * riesgo_norm
"""

import argparse


def calcular_costo_compuesto(
    distancia_norm: float,
    riesgo_norm: float,
    alpha: float = 0.45,
    beta: float = 0.55,
) -> float:
    if alpha < 0 or beta < 0:
        raise ValueError("Los pesos alpha y beta deben ser no negativos.")
    if abs((alpha + beta) - 1.0) > 1e-6:
        raise ValueError("Los pesos alpha y beta deben sumar 1.0.")
    if not (0.0 <= distancia_norm <= 1.0) or not (0.0 <= riesgo_norm <= 1.0):
        raise ValueError("distancia_norm y riesgo_norm deben estar en el rango [0, 1].")
    return round(alpha * distancia_norm + beta * riesgo_norm, 6)


def normalizar_min_max(valores: list[float]) -> list[float]:
    if not valores:
        return []
    minimo = min(valores)
    maximo = max(valores)
    if abs(maximo - minimo) < 1e-12:
        return [0.0 for _ in valores]
    return [(v - minimo) / (maximo - minimo) for v in valores]


def optimizar_candidatas(
    rutas: list[dict],
    alpha: float = 0.45,
    beta: float = 0.55,
) -> list[dict]:
    if not rutas:
        return []

    dist_norms = normalizar_min_max([float(r["DISTANCIA_KM"]) for r in rutas])
    riesgo_norms = normalizar_min_max([float(r["RIESGO_PROMEDIO"]) for r in rutas])

    enriquecidas = []
    for ruta, d_n, r_n in zip(rutas, dist_norms, riesgo_norms):
        copia = dict(ruta)
        copia["DISTANCIA_NORM"] = round(d_n, 6)
        copia["RIESGO_NORM"] = round(r_n, 6)
        copia["COSTO_RUTA"] = calcular_costo_compuesto(d_n, r_n, alpha=alpha, beta=beta)
        enriquecidas.append(copia)

    enriquecidas.sort(key=lambda x: (x["COSTO_RUTA"], x["RIESGO_PROMEDIO"], x["DISTANCIA_KM"]))
    for idx, item in enumerate(enriquecidas, start=1):
        item["RANKING"] = idx
        item["RECOMENDADA"] = idx == 1
    return enriquecidas


def main():
    parser = argparse.ArgumentParser(
        description="Optimiza rutas evaluando el compromiso entre distancia y riesgo."
    )
    parser.add_argument("--input", default="gs://ransa-big-data-2026-lake/gold/grafo_rutas_2026/")
    parser.add_argument("--output", default="gs://ransa-big-data-2026-lake/gold/rutas_optimizadas_2026/")
    parser.add_argument("--alpha", type=float, default=0.45)
    parser.add_argument("--beta", type=float, default=0.55)
    args = parser.parse_args()

    from pyspark.sql import SparkSession
    spark = SparkSession.builder.appName("43_optimize_routes_2026").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    filas = [r.asDict() for r in spark.read.parquet(args.input).collect()]
    optimizadas = optimizar_candidatas(filas, alpha=args.alpha, beta=args.beta)

    if optimizadas:
        df_out = spark.createDataFrame(optimizadas)
        (
            df_out.write
            .mode("overwrite")
            .option("compression", "snappy")
            .parquet(args.output)
        )
        print("RUTAS OPTIMIZADAS GUARDADAS EN:", args.output)

    spark.stop()


if __name__ == "__main__":
    main()
