"""map_utils.py

Utilidades vectorizadas para convertir GEOMETRIA_WKT (LINESTRING / MULTILINESTRING)
o coordenadas inicio/fin a listas (lats, lons) separadas por None y construir
mapas interactivos rápidos con Plotly (carto-positron, sin API keys).
"""

import math
import re
from typing import Any

import plotly.graph_objects as go


PERU_CENTER = {"lat": -9.19, "lon": -75.015}
PERU_DEFAULT_ZOOM = 4.45

COLOR_RISK_LOW = "#5B8C75"       # Verde salvia (menor riesgo)
COLOR_RISK_MEDIUM = "#C58B3B"    # Ámbar (intermedio)
COLOR_RISK_HIGH = "#B85D43"      # Terracota (mayor riesgo)
COLOR_ROUTE_BALANCED = "#166534" # Verde intenso (ruta recomendada)
COLOR_ROUTE_SHORTEST = "#6D5CAE" # Morado (ruta más corta)

_COORD_BLOCK_RE = re.compile(r"\(([^()]+)\)")

ScatterMapClass = getattr(go, "Scattermap", None) or getattr(go, "Scattermapbox")
_USES_MAPLIBRE = hasattr(go, "Scattermap")


def _es_par_valido(lat: float, lon: float) -> bool:
    if math.isnan(lat) or math.isnan(lon) or math.isinf(lat) or math.isinf(lon):
        return False
    return -25.0 <= lat <= 5.0 and -86.0 <= lon <= -65.0


def parsear_nodo_lat_lon(nodo_str: Any) -> tuple[float, float] | None:
    if not nodo_str or not isinstance(nodo_str, str) or "," not in nodo_str:
        return None
    partes = nodo_str.split(",")
    if len(partes) < 2:
        return None
    try:
        lat = float(partes[0].strip())
        lon = float(partes[1].strip())
    except ValueError:
        return None
    return (lat, lon) if _es_par_valido(lat, lon) else None


def extraer_polilineas_tramo(
    registro: dict[str, Any],
    max_puntos_por_linea: int | None = 14,
) -> list[list[tuple[float, float]]]:
    """Convierte GEOMETRIA_WKT o coordenadas de inicio/fin en polilíneas [(lat, lon), ...]."""
    wkt = registro.get("GEOMETRIA_WKT")
    polilineas: list[list[tuple[float, float]]] = []

    if isinstance(wkt, str) and wkt.strip():
        bloques = _COORD_BLOCK_RE.findall(wkt)
        for bloque in bloques:
            puntos: list[tuple[float, float]] = []
            for par_raw in bloque.split(","):
                tokens = par_raw.strip().split()
                if len(tokens) < 2:
                    continue
                try:
                    x = float(tokens[0])
                    y = float(tokens[1])
                except ValueError:
                    continue
                # En WKT estándar: X = longitud, Y = latitud
                if _es_par_valido(y, x):
                    puntos.append((y, x))
                elif _es_par_valido(x, y):
                    puntos.append((x, y))
            if len(puntos) >= 2:
                if max_puntos_por_linea and len(puntos) > max_puntos_por_linea:
                    paso = max(1, (len(puntos) - 1) // (max_puntos_por_linea - 1))
                    reducidos = puntos[::paso]
                    if reducidos[-1] != puntos[-1]:
                        reducidos.append(puntos[-1])
                    puntos = reducidos
                polilineas.append(puntos)

    if polilineas:
        return polilineas

    # Respaldo: LAT_INICIO / LON_INICIO -> LAT_FIN / LON_FIN
    try:
        lat_i = registro.get("LAT_INICIO")
        lon_i = registro.get("LON_INICIO")
        lat_f = registro.get("LAT_FIN")
        lon_f = registro.get("LON_FIN")
        if None not in (lat_i, lon_i, lat_f, lon_f):
            p1 = (float(lat_i), float(lon_i))
            p2 = (float(lat_f), float(lon_f))
            if _es_par_valido(*p1) and _es_par_valido(*p2):
                return [[p1, p2]]
    except (TypeError, ValueError):
        pass

    # Segundo respaldo: NODE_FROM / NODE_TO ("lat,lon")
    p_from = parsear_nodo_lat_lon(registro.get("NODE_FROM"))
    p_to = parsear_nodo_lat_lon(registro.get("NODE_TO"))
    if p_from and p_to:
        return [[p_from, p_to]]

    return []


def convertir_tramos_a_listas_plotly(
    tramos: list[dict[str, Any]],
    max_puntos_por_linea: int | None = 14,
) -> tuple[list[float | None], list[float | None], list[str | None]]:
    """Convierte una colección de tramos en listas (lats, lons, hovers) separadas por None."""
    lats: list[float | None] = []
    lons: list[float | None] = []
    hovers: list[str | None] = []

    for tr in tramos:
        lineas = extraer_polilineas_tramo(tr, max_puntos_por_linea=max_puntos_por_linea)
        if not lineas:
            continue

        id_tramo = tr.get("ID_TRAMO", "N/D")
        ruta = tr.get("RUTA_NORMALIZADA") or tr.get("CODIGO_RUTA") or tr.get("RUTA_JOIN") or "N/D"
        dep = tr.get("DEPARTAMENTO") or "N/D"
        try:
            score_txt = f"{float(tr.get('RISK_SCORE') or 0.0):.4f}"
        except (TypeError, ValueError):
            score_txt = "N/D"
        try:
            km_txt = f"{float(tr.get('LONGITUD_KM') or 0.0):.2f} km"
        except (TypeError, ValueError):
            km_txt = "N/D"
        pred_val = tr.get("MODEL_PREDICTION")
        pred_txt = "Posible afectación (1)" if str(pred_val) == "1" else "Sin señal crítica (0)"

        tooltip = (
            f"<b>Tramo {id_tramo}</b> · {ruta}<br>"
            f"Departamento: {dep} · {km_txt}<br>"
            f"RISK_SCORE: <b>{score_txt}</b><br>"
            f"Predicción: {pred_txt}"
        )

        for linea in lineas:
            for lat, lon in linea:
                lats.append(lat)
                lons.append(lon)
                hovers.append(tooltip)
            lats.append(None)
            lons.append(None)
            hovers.append(None)

    return lats, lons, hovers


def generar_trazo_punteado(
    tramos: list[dict[str, Any]],
) -> tuple[list[float | None], list[float | None], list[str | None]]:
    """Genera segmentos intermitentes separados por None para simular línea punteada en MapLibre."""
    lats: list[float | None] = []
    lons: list[float | None] = []
    hovers: list[str | None] = []

    puntos_corridos: list[tuple[float, float, str]] = []
    for tr in tramos:
        ruta = tr.get("RUTA_JOIN") or "SHORTEST"
        id_t = tr.get("ID_TRAMO", "")
        tip = f"<b>SHORTEST</b> · Tramo {id_t} ({ruta})"
        for linea in extraer_polilineas_tramo(tr, max_puntos_por_linea=None):
            for lat, lon in linea:
                puntos_corridos.append((lat, lon, tip))

    # Subdividir tramos largos e intercalar huecos cada segmento par
    expandidos: list[tuple[float, float, str]] = []
    for i in range(len(puntos_corridos) - 1):
        lat1, lon1, tip = puntos_corridos[i]
        lat2, lon2, _ = puntos_corridos[i + 1]
        dist = math.hypot(lat2 - lat1, lon2 - lon1)
        pasos = max(1, min(8, int(dist / 0.06)))
        for k in range(pasos):
            t_a = k / pasos
            t_b = (k + 0.58) / pasos
            expandidos.append((lat1 + (lat2 - lat1) * t_a, lon1 + (lon2 - lon1) * t_a, tip))
            expandidos.append((lat1 + (lat2 - lat1) * t_b, lon1 + (lon2 - lon1) * t_b, tip))
            lats.extend([expandidos[-2][0], expandidos[-1][0], None])
            lons.extend([expandidos[-2][1], expandidos[-1][1], None])
            hovers.extend([tip, tip, None])

    return lats, lons, hovers


def calcular_encuadre_mapa(
    lats: list[float | None],
    lons: list[float | None],
    zoom_default: float = PERU_DEFAULT_ZOOM,
) -> tuple[dict[str, float], float]:
    lats_v = [x for x in lats if x is not None]
    lons_v = [x for x in lons if x is not None]
    if not lats_v or not lons_v:
        return dict(PERU_CENTER), zoom_default

    lat_min, lat_max = min(lats_v), max(lats_v)
    lon_min, lon_max = min(lons_v), max(lons_v)
    centro = {
        "lat": (lat_min + lat_max) / 2.0,
        "lon": (lon_min + lon_max) / 2.0,
    }
    span = max(lat_max - lat_min, lon_max - lon_min)
    if span < 0.03:
        zoom = 11.2
    elif span < 0.12:
        zoom = 9.6
    elif span < 0.45:
        zoom = 8.1
    elif span < 1.5:
        zoom = 6.9
    elif span < 4.2:
        zoom = 5.8
    else:
        zoom = zoom_default
    return centro, zoom


def _aplicar_layout_mapa(
    fig: go.Figure,
    centro: dict[str, float],
    zoom: float,
    altura: int = 520,
) -> go.Figure:
    config_mapa = {
        "style": "carto-positron",
        "center": centro,
        "zoom": zoom,
    }
    layout_kwargs: dict[str, Any] = {
        "height": altura,
        "margin": {"l": 0, "r": 0, "t": 0, "b": 0},
        "paper_bgcolor": "#FFFFFF",
        "plot_bgcolor": "#FFFFFF",
        "showlegend": False,
        "hoverlabel": {
            "bgcolor": "#FFFFFF",
            "bordercolor": "#D5DFDA",
            "font": {"color": "#132A21", "size": 12, "family": "Inter, system-ui, sans-serif"},
        },
    }
    if _USES_MAPLIBRE:
        layout_kwargs["map"] = config_mapa
    else:
        layout_kwargs["mapbox"] = config_mapa

    fig.update_layout(**layout_kwargs)
    return fig


def construir_mapa_red_riesgo(
    tramos: list[dict[str, Any]],
    altura: int = 510,
    auto_encuadre: bool = False,
) -> go.Figure:
    bajos, medios, altos = [], [], []
    for tr in tramos:
        try:
            sc = float(tr.get("RISK_SCORE") or 0.0)
        except (TypeError, ValueError):
            sc = 0.0
        if sc >= 0.60:
            altos.append(tr)
        elif sc >= 0.35:
            medios.append(tr)
        else:
            bajos.append(tr)

    fig = go.Figure()
    todas_lats: list[float | None] = []
    todas_lons: list[float | None] = []

    capas = [
        ("Menor exposición", bajos, COLOR_RISK_LOW, 1.7),
        ("Exposición intermedia", medios, COLOR_RISK_MEDIUM, 2.0),
        ("Mayor exposición", altos, COLOR_RISK_HIGH, 2.5),
    ]

    for nombre, grupo, color, grosor in capas:
        if not grupo:
            continue
        lats, lons, hovers = convertir_tramos_a_listas_plotly(grupo, max_puntos_por_linea=12)
        if not lats:
            continue
        todas_lats.extend(lats)
        todas_lons.extend(lons)
        fig.add_trace(
            ScatterMapClass(
                lat=lats,
                lon=lons,
                mode="lines",
                line={"width": grosor, "color": color},
                text=hovers,
                hoverinfo="text",
                name=nombre,
            )
        )

    if auto_encuadre and todas_lats:
        centro, zoom = calcular_encuadre_mapa(todas_lats, todas_lons)
    else:
        centro, zoom = dict(PERU_CENTER), PERU_DEFAULT_ZOOM

    return _aplicar_layout_mapa(fig, centro=centro, zoom=zoom, altura=altura)


def construir_mapa_comparacion_rutas(
    segmentos_detalle: list[dict[str, Any]],
    origen_str: str | None = None,
    destino_str: str | None = None,
    altura: int = 540,
) -> go.Figure:
    fig = go.Figure()
    seg_balanced = [s for s in segmentos_detalle if s.get("SCENARIO") == "BALANCED"]
    seg_shortest = [s for s in segmentos_detalle if s.get("SCENARIO") == "SHORTEST"]

    todas_lats: list[float | None] = []
    todas_lons: list[float | None] = []

    if seg_shortest:
        s_lats, s_lons, s_hov = generar_trazo_punteado(seg_shortest)
        todas_lats.extend(s_lats)
        todas_lons.extend(s_lons)
        fig.add_trace(
            ScatterMapClass(
                lat=s_lats,
                lon=s_lons,
                mode="lines",
                line={"width": 3.0, "color": COLOR_ROUTE_SHORTEST},
                text=s_hov,
                hoverinfo="text",
                name="SHORTEST · menor distancia",
            )
        )

    if seg_balanced:
        b_lats, b_lons, b_hov = convertir_tramos_a_listas_plotly(
            seg_balanced, max_puntos_por_linea=None
        )
        todas_lats.extend(b_lats)
        todas_lons.extend(b_lons)
        fig.add_trace(
            ScatterMapClass(
                lat=b_lats,
                lon=b_lons,
                mode="lines",
                line={"width": 4.2, "color": COLOR_ROUTE_BALANCED},
                text=b_hov,
                hoverinfo="text",
                name="BALANCED · recomendada",
            )
        )

    p_origen = parsear_nodo_lat_lon(origen_str)
    p_destino = parsear_nodo_lat_lon(destino_str)
    if p_origen is None and seg_balanced:
        l_ini = extraer_polilineas_tramo(seg_balanced[0], max_puntos_por_linea=None)
        if l_ini:
            p_origen = l_ini[0][0]
    if p_destino is None and seg_balanced:
        l_fin = extraer_polilineas_tramo(seg_balanced[-1], max_puntos_por_linea=None)
        if l_fin:
            p_destino = l_fin[-1][-1]

    for punto, etiqueta, color_p in (
        (p_origen, "Nodo de origen", "#0D2A1F"),
        (p_destino, "Nodo de destino", "#166534"),
    ):
        if punto:
            todas_lats.append(punto[0])
            todas_lons.append(punto[1])
            fig.add_trace(
                ScatterMapClass(
                    lat=[punto[0]],
                    lon=[punto[1]],
                    mode="markers",
                    marker={"size": 10, "color": color_p},
                    text=[f"<b>{etiqueta}</b><br>({punto[0]:.4f}, {punto[1]:.4f})"],
                    hoverinfo="text",
                    name=etiqueta,
                )
            )

    centro, zoom = calcular_encuadre_mapa(todas_lats, todas_lons, zoom_default=5.8)
    return _aplicar_layout_mapa(fig, centro=centro, zoom=zoom, altura=altura)


def construir_mapa_detalle_tramo(
    tramo: dict[str, Any],
    altura: int = 430,
) -> go.Figure:
    fig = go.Figure()
    lats, lons, hovers = convertir_tramos_a_listas_plotly([tramo], max_puntos_por_linea=None)

    try:
        sc = float(tramo.get("RISK_SCORE") or 0.0)
    except (TypeError, ValueError):
        sc = 0.0
    color_tramo = (
        COLOR_RISK_HIGH if sc >= 0.60 else COLOR_RISK_MEDIUM if sc >= 0.35 else COLOR_RISK_LOW
    )

    if lats:
        fig.add_trace(
            ScatterMapClass(
                lat=lats,
                lon=lons,
                mode="lines",
                line={"width": 5.0, "color": color_tramo},
                text=hovers,
                hoverinfo="text",
                name="Tramo seleccionado",
            )
        )

        puntos_validos = [
            (la, lo) for la, lo in zip(lats, lons) if la is not None and lo is not None
        ]
        if puntos_validos:
            ini = puntos_validos[0]
            fin = puntos_validos[-1]
            fig.add_trace(
                ScatterMapClass(
                    lat=[ini[0], fin[0]],
                    lon=[ini[1], fin[1]],
                    mode="markers",
                    marker={"size": 10, "color": "#0F3528"},
                    text=[
                        f"<b>Inicio tramo {tramo.get('ID_TRAMO')}</b><br>({ini[0]:.5f}, {ini[1]:.5f})",
                        f"<b>Fin tramo {tramo.get('ID_TRAMO')}</b><br>({fin[0]:.5f}, {fin[1]:.5f})",
                    ],
                    hoverinfo="text",
                    name="Extremos del tramo",
                )
            )

    centro, zoom = calcular_encuadre_mapa(lats, lons, zoom_default=7.5)
    return _aplicar_layout_mapa(fig, centro=centro, zoom=zoom, altura=altura)
