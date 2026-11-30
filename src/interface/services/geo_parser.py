"""geo_parser.py

Parser robusto de geometrías GeoJSON para visualización en PyDeck.
Soporta LineString, MultiLineString y GeometryCollection.
Para MultiLineString genera paths independientes conservando todos los atributos.
Mantiene las coordenadas GeoJSON en orden [longitud, latitud].
"""

import json


def get_risk_color(score: float) -> list[int]:
    """Retorna color RGBA según el rango de RISK_SCORE:
    - score < 0.3  -> Verde
    - 0.3 a 0.6    -> Naranja
    - > 0.6        -> Rojo
    """
    try:
        val = float(score)
    except (ValueError, TypeError):
        val = 0.0

    if val < 0.30:
        return [72, 187, 120, 210]   # Verde (#48BB78)
    elif val <= 0.60:
        return [246, 173, 85, 210]  # Naranja (#F6AD55)
    else:
        return [229, 62, 62, 230]    # Rojo (#E53E3E)


def parse_geojson_to_paths(
    raw_geo,
    props: dict,
    color_override: list[int] = None,
) -> tuple[list[dict], int, int]:
    """Parsea una geometría GeoJSON (str o dict) a una lista de paths independientes para PyDeck.

    Soporta:
        - LineString: genera 1 path.
        - MultiLineString: genera N paths independientes (uno por sublínea),
          sin unir artificialmente los extremos.
        - GeometryCollection: extrae recursivamente todos los LineString y MultiLineString.
        - Feature: extrae la propiedad 'geometry'.

    Retorna:
        tuple (paths_generados, geometrias_procesadas, geometrias_omitidas)
    """
    if not raw_geo:
        return [], 0, 1

    try:
        geo_dict = json.loads(raw_geo) if isinstance(raw_geo, str) else raw_geo
    except Exception:
        return [], 0, 1

    if not isinstance(geo_dict, dict):
        return [], 0, 1

    # Si viene envuelto en un objeto Feature
    if geo_dict.get("type") == "Feature":
        geo_dict = geo_dict.get("geometry", {})
        if not isinstance(geo_dict, dict):
            return [], 0, 1

    # Determinar color
    if color_override is not None:
        path_color = color_override
    else:
        path_color = get_risk_color(props.get("RISK_SCORE", 0.0))

    paths = []
    procesadas = 0
    omitidas = 0

    def _extract(geom):
        nonlocal procesadas, omitidas
        if not isinstance(geom, dict):
            omitidas += 1
            return

        g_type = geom.get("type")
        coords = geom.get("coordinates")

        if g_type == "LineString":
            if coords and isinstance(coords, list) and len(coords) >= 2:
                # Validar y asegurar orden [longitud, latitud]
                valid_coords = []
                for pt in coords:
                    if isinstance(pt, (list, tuple)) and len(pt) >= 2:
                        try:
                            valid_coords.append([float(pt[0]), float(pt[1])])
                        except (ValueError, TypeError):
                            continue
                if len(valid_coords) >= 2:
                    item = {"path": valid_coords, "color": path_color}
                    item.update(props)
                    paths.append(item)
                    procesadas += 1
                else:
                    omitidas += 1
            else:
                omitidas += 1

        elif g_type == "MultiLineString":
            if coords and isinstance(coords, list) and len(coords) > 0:
                sub_count = 0
                for subline in coords:
                    if subline and isinstance(subline, list) and len(subline) >= 2:
                        valid_sub = []
                        for pt in subline:
                            if isinstance(pt, (list, tuple)) and len(pt) >= 2:
                                try:
                                    valid_sub.append([float(pt[0]), float(pt[1])])
                                except (ValueError, TypeError):
                                    continue
                        # Cada sublínea es un path independiente (NO se unen artificialmente)
                        if len(valid_sub) >= 2:
                            item = {"path": valid_sub, "color": path_color}
                            item.update(props)
                            paths.append(item)
                            sub_count += 1
                if sub_count > 0:
                    procesadas += 1
                else:
                    omitidas += 1
            else:
                omitidas += 1

        elif g_type == "GeometryCollection":
            geoms = geom.get("geometries", [])
            if geoms and isinstance(geoms, list) and len(geoms) > 0:
                for sub_geom in geoms:
                    _extract(sub_geom)
            else:
                omitidas += 1

        else:
            # Geometrías no lineales (Point, Polygon, etc.) se contabilizan como omitidas
            omitidas += 1

    _extract(geo_dict)
    return paths, procesadas, omitidas
