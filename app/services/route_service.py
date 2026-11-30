"""route_service.py

Servicio de dominio para recalcular rankings dinámicos según la prioridad
del planificador entre distancia (alpha) y riesgo (beta).

Soporta tanto el esquema real de BigQuery (`TOTAL_DISTANCE_KM`, `WEIGHTED_RISK_SCORE`)
como el esquema legacy/unitario (`DISTANCIA_KM`, `RIESGO_PROMEDIO`).
"""

import math
from typing import Any


def _to_safe_float(valor: Any, default: float = 0.0) -> float:
    if valor is None or valor == "":
        return default
    try:
        numero = float(valor)
    except (TypeError, ValueError):
        return default
    if math.isnan(numero) or math.isinf(numero):
        return default
    return numero


def _extraer_distancia(registro: dict[str, Any]) -> float:
    if registro.get("TOTAL_DISTANCE_KM") is not None:
        return _to_safe_float(registro.get("TOTAL_DISTANCE_KM"), 0.0)
    return _to_safe_float(registro.get("DISTANCIA_KM"), 0.0)


def _extraer_riesgo(registro: dict[str, Any]) -> float:
    if registro.get("WEIGHTED_RISK_SCORE") is not None:
        return _to_safe_float(registro.get("WEIGHTED_RISK_SCORE"), 0.0)
    return _to_safe_float(registro.get("RIESGO_PROMEDIO"), 0.0)


def ponderar_alternativas(
    alternativas: list[dict[str, Any]] | None,
    alpha_distancia: float = 0.45,
) -> list[dict[str, Any]]:
    alpha = _to_safe_float(alpha_distancia, -1.0)
    if not (0.0 <= alpha <= 1.0):
        raise ValueError("alpha_distancia debe encontrarse en el rango [0, 1].")
    beta_riesgo = round(1.0 - alpha, 6)

    if not alternativas:
        return []

    filas_validas = [a for a in alternativas if isinstance(a, dict)]
    if not filas_validas:
        return []

    distancias = [_extraer_distancia(a) for a in filas_validas]
    riesgos = [_extraer_riesgo(a) for a in filas_validas]

    d_min, d_max = min(distancias), max(distancias)
    r_min, r_max = min(riesgos), max(riesgos)

    salida = []
    for alt, d, r in zip(filas_validas, distancias, riesgos):
        d_norm = 0.0 if abs(d_max - d_min) < 1e-12 else (d - d_min) / (d_max - d_min)
        r_norm = 0.0 if abs(r_max - r_min) < 1e-12 else (r - r_min) / (r_max - r_min)
        costo = round(alpha * d_norm + beta_riesgo * r_norm, 6)
        item = dict(alt)
        item["DISTANCIA_NORM"] = round(d_norm, 6)
        item["RIESGO_NORM"] = round(r_norm, 6)
        item["COSTO_DINAMICO"] = costo
        salida.append(item)

    salida.sort(
        key=lambda x: (
            x["COSTO_DINAMICO"],
            _extraer_riesgo(x),
            _extraer_distancia(x),
        )
    )
    for idx, item in enumerate(salida, start=1):
        item["RANKING_DINAMICO"] = idx
        item["RECOMENDADA"] = idx == 1
    return salida
