"""_02_planificar_ruta.py

Página Principal de Planificación de Rutas Logísticas.
Compara distancia y exposición estimada entre escenarios SHORTEST, BALANCED y RISK_PRIORITY.
Basada fielmente en el diseño visual corporativo del Figma.
Utiliza render_html para un renderizado seguro de componentes y geo_parser para geometrías.
"""

import streamlit as st
import pydeck as pdk
from src.interface.services.bigquery_service import (
    obtener_comparacion_rutas,
    obtener_geometrias_ruta_recomendada,
)
from src.interface.services.geo_parser import parse_geojson_to_paths
from src.interface.components.components import (
    render_section_label,
    render_disclaimer,
    render_html,
)


def render():
    render_section_label("DECISIONES DE RUTA")
    st.markdown("<h2 style='color: #1A202C; font-weight: 800; margin-top: 0;'>Planificación de rutas</h2>", unsafe_allow_html=True)
    st.markdown("<p style='color: #718096; font-size: 0.90rem; margin-top: -8px;'>Compara distancia y exposición estimada para decidir con más contexto.</p>", unsafe_allow_html=True)
    st.markdown("<div style='height: 12px;'></div>", unsafe_allow_html=True)

    # 1. Selector de Origen / Destino (Caso de Demostración Validado)
    render_html("<div style='background: #FFFFFF; border: 1px solid #E2E8F0; border-radius: 12px; padding: 18px 24px; margin-bottom: 24px;'>")

    c_orig, c_swap, c_dest, c_btn = st.columns([3, 0.4, 3, 1.8])

    with c_orig:
        st.markdown("<div style='font-size: 0.72rem; font-weight: 700; color: #718096; margin-bottom: 4px;'>ORIGEN</div>", unsafe_allow_html=True)
        st.selectbox(
            "Origen",
            options=["🟢 Nodo de origen · demostración (-14.29199, -71.21986)"],
            index=0,
            label_visibility="collapsed",
            key="orig_select",
        )

    with c_swap:
        st.markdown("<div style='text-align: center; padding-top: 28px; font-size: 1.2rem; color: #718096;'>⇄</div>", unsafe_allow_html=True)

    with c_dest:
        st.markdown("<div style='font-size: 0.72rem; font-weight: 700; color: #718096; margin-bottom: 4px;'>DESTINO</div>", unsafe_allow_html=True)
        st.selectbox(
            "Destino",
            options=["⚫ Nodo de destino · demostración (-15.14159, -74.98068)"],
            index=0,
            label_visibility="collapsed",
            key="dest_select",
        )

    with c_btn:
        st.markdown("<div style='padding-top: 24px;'></div>", unsafe_allow_html=True)
        btn_analizar = st.button("Analizar rutas →", use_container_width=True)

    render_html("</div>")

    # 2. Consultar datos de rutas en BigQuery
    df_rutas = obtener_comparacion_rutas()

    col_izq, col_der = st.columns([2.1, 2.9])

    with col_izq:
        render_html(
            """
            <div style="margin-bottom: 14px;">
                <div style="font-weight: 700; font-size: 1.05rem; color: #1A202C;">Alternativas calculadas</div>
                <div style="font-size: 0.74rem; color: #718096;">Caso de demostración validado sobre la Red Vial Nacional</div>
            </div>
            """
        )

        row_short = df_rutas[df_rutas["SCENARIO"] == "SHORTEST"].iloc[0] if not df_rutas[df_rutas["SCENARIO"] == "SHORTEST"].empty else None
        row_bal = df_rutas[df_rutas["SCENARIO"] == "BALANCED"].iloc[0] if not df_rutas[df_rutas["SCENARIO"] == "BALANCED"].empty else None
        row_risk = df_rutas[df_rutas["SCENARIO"] == "RISK_PRIORITY"].iloc[0] if not df_rutas[df_rutas["SCENARIO"] == "RISK_PRIORITY"].empty else None

        # ── TARJETA 01: SHORTEST ──
        dist_short = f"{float(row_short['DISTANCIA_KM']):.2f}" if row_short is not None else "841.53"
        exp_short = f"{float(row_short['EXPOSICION_ACUMULADA']):.2f}" if row_short is not None else "553.93"
        segs_short = int(row_short["SEGMENTOS"]) if row_short is not None else 101

        render_html(
            f"""
            <div style="background: #FFFFFF; border: 1px solid #E2E8F0; border-radius: 12px; padding: 18px 20px; margin-bottom: 14px;">
                <div style="display: flex; justify-content: space-between; align-items: center; margin-bottom: 10px;">
                    <div style="display: flex; align-items: center; gap: 8px;">
                        <span style="font-size: 0.76rem; color: #A0AEC0; font-weight: 700;">01</span>
                        <span style="font-weight: 700; font-size: 0.95rem; color: #2D3748;">Ruta más corta</span>
                    </div>
                    <span style="font-size: 0.72rem; color: #718096;">{segs_short} tramos</span>
                </div>
                <div style="margin-bottom: 12px;">
                    <span style="background: #EDF2F7; color: #4A5568; font-size: 0.68rem; font-weight: 700; padding: 3px 8px; border-radius: 4px;">
                        SHORTEST
                    </span>
                </div>
                <div style="display: flex; gap: 36px;">
                    <div>
                        <div style="display: flex; align-items: baseline; gap: 4px;">
                            <span style="font-size: 1.55rem; font-weight: 800; color: #1A202C;">{dist_short}</span>
                            <span style="font-size: 0.78rem; color: #718096; font-weight: 500;">km</span>
                        </div>
                        <div style="font-size: 0.70rem; color: #A0AEC0;">Distancia</div>
                    </div>
                    <div>
                        <div style="font-size: 1.55rem; font-weight: 800; color: #1A202C;">{exp_short}</div>
                        <div style="font-size: 0.70rem; color: #A0AEC0;">Exposición acumulada</div>
                    </div>
                </div>
            </div>
            """
        )

        # ── TARJETA 02: BALANCED (RECOMENDADA) ──
        dist_bal = f"{float(row_bal['DISTANCIA_KM']):.2f}" if row_bal is not None else "886.85"
        exp_bal = f"{float(row_bal['EXPOSICION_ACUMULADA']):.2f}" if row_bal is not None else "354.55"
        segs_bal = int(row_bal["SEGMENTOS"]) if row_bal is not None else 269
        red_exp = f"{float(row_bal['REDUCCION_EXPOSICION_PCT']):.2f}" if row_bal is not None else "35.99"
        inc_dist = f"{float(row_bal['DISTANCE_INCREASE_PCT'] if 'DISTANCE_INCREASE_PCT' in row_bal else row_bal.get('INCREMENTO_DISTANCIA_PCT', 5.39)):.2f}"

        render_html(
            f"""
            <div style="background: #FFFFFF; border: 2px solid #2E8540; border-radius: 12px; padding: 18px 20px; margin-bottom: 14px; box-shadow: 0 4px 12px rgba(46, 133, 64, 0.08);">
                <div style="display: flex; justify-content: space-between; align-items: center; margin-bottom: 10px;">
                    <div style="display: flex; align-items: center; gap: 8px;">
                        <span style="font-size: 0.76rem; color: #2E8540; font-weight: 700;">02</span>
                        <span style="font-weight: 800; font-size: 0.98rem; color: #1A202C;">Ruta recomendada</span>
                    </div>
                    <span style="font-size: 0.72rem; color: #718096;">{segs_bal} tramos</span>
                </div>
                <div style="margin-bottom: 14px;">
                    <span style="background: #E8F5E9; color: #1B5E39; font-size: 0.70rem; font-weight: 800; padding: 4px 10px; border-radius: 6px;">
                        BALANCED · RECOMENDADA
                    </span>
                </div>
                <div style="display: flex; gap: 36px; margin-bottom: 14px;">
                    <div>
                        <div style="display: flex; align-items: baseline; gap: 4px;">
                            <span style="font-size: 1.65rem; font-weight: 800; color: #1A202C;">{dist_bal}</span>
                            <span style="font-size: 0.78rem; color: #718096; font-weight: 500;">km</span>
                        </div>
                        <div style="font-size: 0.70rem; color: #A0AEC0;">Distancia</div>
                    </div>
                    <div>
                        <div style="font-size: 1.65rem; font-weight: 800; color: #1A202C;">{exp_bal}</div>
                        <div style="font-size: 0.70rem; color: #A0AEC0;">Exposición acumulada</div>
                    </div>
                </div>
                <div style="background: #F0FFF4; border-radius: 8px; padding: 10px 14px; border-left: 3px solid #2E8540;">
                    <div style="font-size: 1.15rem; font-weight: 800; color: #1B5E39;">
                        ↘ {red_exp} %
                    </div>
                    <div style="font-size: 0.74rem; font-weight: 700; color: #2E8540;">
                        menos exposición al riesgo
                    </div>
                    <div style="font-size: 0.70rem; color: #718096; margin-top: 2px;">
                        a cambio de {inc_dist} % más distancia
                    </div>
                </div>
            </div>
            """
        )

        # ── TARJETA 03: RISK_PRIORITY ──
        dist_risk = f"{float(row_risk['DISTANCIA_KM']):.2f}" if row_risk is not None else "886.85"
        exp_risk = f"{float(row_risk['EXPOSICION_ACUMULADA']):.2f}" if row_risk is not None else "354.55"
        segs_risk = int(row_risk["SEGMENTOS"]) if row_risk is not None else 269

        render_html(
            f"""
            <div style="background: #FFFFFF; border: 1px solid #E2E8F0; border-radius: 12px; padding: 18px 20px;">
                <div style="display: flex; justify-content: space-between; align-items: center; margin-bottom: 10px;">
                    <div style="display: flex; align-items: center; gap: 8px;">
                        <span style="font-size: 0.76rem; color: #A0AEC0; font-weight: 700;">03</span>
                        <span style="font-weight: 700; font-size: 0.95rem; color: #2D3748;">Prioridad al riesgo</span>
                    </div>
                    <span style="font-size: 0.72rem; color: #718096;">{segs_risk} tramos</span>
                </div>
                <div style="margin-bottom: 10px;">
                    <span style="background: #EDF2F7; color: #4A5568; font-size: 0.68rem; font-weight: 700; padding: 3px 8px; border-radius: 4px;">
                        RISK_PRIORITY
                    </span>
                </div>
                <div style="display: flex; gap: 36px;">
                    <div>
                        <div style="display: flex; align-items: baseline; gap: 4px;">
                            <span style="font-size: 1.4rem; font-weight: 800; color: #1A202C;">{dist_risk}</span>
                            <span style="font-size: 0.78rem; color: #718096; font-weight: 500;">km</span>
                        </div>
                        <div style="font-size: 0.70rem; color: #A0AEC0;">Distancia</div>
                    </div>
                    <div>
                        <div style="font-size: 1.4rem; font-weight: 800; color: #1A202C;">{exp_risk}</div>
                        <div style="font-size: 0.70rem; color: #A0AEC0;">Exposición acumulada</div>
                    </div>
                </div>
                <div style="font-size: 0.72rem; color: #718096; margin-top: 8px;">
                    Mayor penalización de tramos de alto score. En este caso coincide con el trazado BALANCED.
                </div>
            </div>
            """
        )

    with col_der:
        render_html(
            """
            <div style="background: #FFFFFF; border: 1px solid #E2E8F0; border-radius: 12px 12px 0 0; padding: 14px 20px;">
                <div style="display: flex; justify-content: space-between; align-items: center;">
                    <div style="display: flex; align-items: center; gap: 8px;">
                        <span style="background: #E8F5E9; color: #1B5E39; font-size: 0.72rem; font-weight: 800; padding: 3px 10px; border-radius: 6px;">
                            ● BALANCED seleccionada
                        </span>
                        <span style="font-size: 0.74rem; color: #718096;">Comparación de trazados</span>
                    </div>
                </div>
            </div>
            """
        )

        df_geom = obtener_geometrias_ruta_recomendada()
        lineas_mapa = []

        if not df_geom.empty and "GEOJSON" in df_geom.columns:
            for _, row in df_geom.iterrows():
                raw_geo = row.get("GEOJSON")
                sc = str(row.get("SCENARIO", "BALANCED"))
                score_val = float(row.get("RISK_SCORE", 0.3) or 0.3)

                if sc == "BALANCED":
                    clr = [46, 133, 64, 240]    # Verde sólido
                elif sc == "SHORTEST":
                    clr = [74, 85, 104, 200]    # Gris oscuro
                else:
                    clr = [221, 107, 32, 220]   # Ámbar

                props = {
                    "scenario": sc,
                    "id": str(row.get("ID_TRAMO", "")),
                    "score": f"{score_val:.4f}",
                }
                sub_paths, _, _ = parse_geojson_to_paths(raw_geo, props, color_override=clr)
                lineas_mapa.extend(sub_paths)

        layer_rutas = pdk.Layer(
            "PathLayer",
            data=lineas_mapa,
            get_path="path",
            get_color="color",
            width_min_pixels=3,
            width_max_pixels=6,
            pickable=True,
        )

        # Nodos de Origen y Destino
        puntos_od = [
            {"name": "Origen (DEMO)", "coordinates": [-71.21986, -14.29199], "color": [46, 133, 64, 255]},
            {"name": "Destino (DEMO)", "coordinates": [-74.98068, -15.14159], "color": [26, 32, 44, 255]},
        ]
        layer_od = pdk.Layer(
            "ScatterplotLayer",
            data=puntos_od,
            get_position="coordinates",
            get_color="color",
            get_radius=12000,
            pickable=True,
        )

        view_rutas = pdk.ViewState(
            latitude=-14.8,
            longitude=-73.2,
            zoom=6.2,
            pitch=0,
        )

        st.pydeck_chart(
            pdk.Deck(
                layers=[layer_rutas, layer_od],
                initial_view_state=view_rutas,
                map_style="light",
                tooltip={"text": "Escenario: {scenario}\nTramo: {id}\nScore: {score}"},
            ),
            use_container_width=True,
        )

        render_html(
            """
            <div style="background: #FFFFFF; border: 1px solid #E2E8F0; border-top: none; border-radius: 0 0 12px 12px; padding: 12px 20px;">
                <div style="display: flex; gap: 24px; align-items: center; font-size: 0.74rem; color: #718096;">
                    <span style="display: flex; align-items: center; gap: 6px;">
                        <span style="color: #2E8540; font-weight: 800;">━━</span> <b>BALANCED</b> · recomendada
                    </span>
                    <span style="display: flex; align-items: center; gap: 6px;">
                        <span style="color: #4A5568; font-weight: 800;">╍╍</span> <b>SHORTEST</b> · menor distancia
                    </span>
                    <span style="display: flex; align-items: center; gap: 4px;">
                        <span style="color: #2E8540;">●</span> Origen
                    </span>
                    <span style="display: flex; align-items: center; gap: 4px;">
                        <span style="color: #1A202C;">●</span> Destino
                    </span>
                </div>
                <div style="font-size: 0.67rem; color: #A0AEC0; margin-top: 4px;">
                    Geometrías reales obtenidas desde BigQuery (`vw_mapa_ruta_recomendada` y `rutas_recomendadas_detalle`).
                </div>
            </div>
            """
        )

    # 3. Advertencia oficial
    render_disclaimer(
        "La alternativa recomendada equilibra distancia y exposición al riesgo mediante optimización multiobjetivo (Dijkstra sobre grafo vial). "
        "El sistema es una herramienta de apoyo a la planificación logística batch y no sustituye la verificación operativa de condiciones viales en tiempo real."
    )
