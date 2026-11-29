"""route_service.py

Servicio de dominio para recalcular rankings dinámicos según la prioridad
del planificador entre distancia (alpha) y riesgo (beta).
"""


def ponderar_alternativas(
    alternativas: list[dict],
    alpha_distancia: float = 0.45,
) -> list[dict]:
    if not (0.0 <= alpha_distancia <= 1.0):
        raise ValueError("alpha_distancia debe encontrarse en el rango [0, 1].")
    beta_riesgo = round(1.0 - alpha_distancia, 6)

    if not alternativas:
        return []

    distancias = [float(a.get("DISTANCIA_KM", 0.0)) for a in alternativas]
    riesgos = [float(a.get("RIESGO_PROMEDIO", 0.0)) for a in alternativas]

    d_min, d_max = min(distancias), max(distancias)
    r_min, r_max = min(riesgos), max(riesgos)

    salida = []
    for alt in alternativas:
        d = float(alt.get("DISTANCIA_KM", 0.0))
        r = float(alt.get("RIESGO_PROMEDIO", 0.0))
        d_norm = 0.0 if d_max == d_min else (d - d_min) / (d_max - d_min)
        r_norm = 0.0 if r_max == r_min else (r - r_min) / (r_max - r_min)
        costo = round(alpha_distancia * d_norm + beta_riesgo * r_norm, 6)
        item = dict(alt)
        item["COSTO_DINAMICO"] = costo
        salida.append(item)

    salida.sort(key=lambda x: x["COSTO_DINAMICO"])
    for idx, item in enumerate(salida, start=1):
        item["RANKING_DINAMICO"] = idx
        item["RECOMENDADA"] = idx == 1
    return salida
