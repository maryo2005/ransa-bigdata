"""_03_mapa_riesgo.py

Página de Mapa de Riesgo Vial.
Permite explorar los 7,058 tramos de la Red Vial Nacional con filtros interactivos
por ruta, departamento, nivel de score y predicción del modelo Random Forest.
Incorpora parser robusto de GeoJSON (LineString, MultiLineString, GeometryCollection)
y telemetría de procesamiento geoespacial.
"""

import streamlit as st
import pydeck as pdk
from src.interface.services.bigquery_service import (
    obtener_tramos_riesgo_mapa,
    obtener_departamentos,
    obtener_rutas_unicas,
    obtener_kpis_globales,
)
from src.interface.services.geo_parser import (
    parse_geojson_to_paths,
    get_risk_color,
)
from src.interface.components.components import (
    render_section_label,
    render_disclaimer,
    render_html,
)


def render():
    render_section_label("INTELIGENCIA LOGÍSTICA")
    st.markdown("<h2 style='color: #1A202C; font-weight: 800; margin-top: 0;'>Mapa de riesgo vial</h2>", unsafe_allow_html=True)
    st.markdown("<p style='color: #718096; font-size: 0.90rem; margin-top: -8px;'>Explora los tramos y prioriza aquellos que requieren una revisión más detallada.</p>", unsafe_allow_html=True)
    st.markdown("<div style='height: 12px;'></div>", unsafe_allow_html=True)

    # 1. Filtros Superiores
    render_html("<div style='background: #FFFFFF; border: 1px solid #E2E8F0; border-radius: 12px; padding: 16px 20px; margin-bottom: 20px;'>")
    f1, f2, f3, f4 = st.columns(4)

    with f1:
        st.markdown("<div style='font-size: 0.70rem; font-weight: 700; color: #718096; margin-bottom: 4px;'>RUTA VIAL</div>", unsafe_allow_html=True)
        rutas = ["Todas las rutas"] + obtener_rutas_unicas()
        ruta_sel = st.selectbox("Ruta", rutas, label_visibility="collapsed", key="filtro_ruta")

    with f2:
        st.markdown("<div style='font-size: 0.70rem; font-weight: 700; color: #718096; margin-bottom: 4px;'>DEPARTAMENTO</div>", unsafe_allow_html=True)
        deptos = ["Todos los departamentos"] + obtener_departamentos()
        depto_sel = st.selectbox("Departamento", deptos, label_visibility="collapsed", key="filtro_depto")

    with f3:
        st.markdown("<div style='font-size: 0.70rem; font-weight: 700; color: #718096; margin-bottom: 4px;'>NIVEL / SCORE DE RIESGO</div>", unsafe_allow_html=True)
        niveles = ["Todos los niveles", "Alto (> 0.6)", "Medio (0.3 a 0.6)", "Bajo (< 0.3)"]
        nivel_sel = st.selectbox("Nivel", niveles, label_visibility="collapsed", key="filtro_nivel")

    with f4:
        st.markdown("<div style='font-size: 0.70rem; font-weight: 700; color: #718096; margin-bottom: 4px;'>PREDICCIÓN DE AFECTACIÓN</div>", unsafe_allow_html=True)
        preds = ["Todos los estados", "Con afectación (MODEL_PREDICTION = 1)", "Sin afectación (MODEL_PREDICTION = 0)"]
        pred_sel = st.selectbox("Predicción", preds, label_visibility="collapsed", key="filtro_pred")

    render_html("</div>")

    # 2. Carga y Filtrado de Datos
    df_tramos = obtener_tramos_riesgo_mapa()
    registros_recibidos = len(df_tramos)
    df_filtrado = df_tramos.copy() if not df_tramos.empty else df_tramos

    if not df_filtrado.empty:
        if ruta_sel != "Todas las rutas":
            df_filtrado = df_filtrado[df_filtrado["RUTA_JOIN"] == ruta_sel]
        if depto_sel != "Todos los departamentos":
            df_filtrado = df_filtrado[df_filtrado["DEPARTAMENTO"] == depto_sel]
        if nivel_sel == "Alto (> 0.6)":
            df_filtrado = df_filtrado[df_filtrado["RISK_SCORE"] > 0.60]
        elif nivel_sel == "Medio (0.3 a 0.6)":
            df_filtrado = df_filtrado[(df_filtrado["RISK_SCORE"] >= 0.30) & (df_filtrado["RISK_SCORE"] <= 0.60)]
        elif nivel_sel == "Bajo (< 0.3)":
            df_filtrado = df_filtrado[df_filtrado["RISK_SCORE"] < 0.30]
        if "MODEL_PREDICTION = 1" in pred_sel:
            df_filtrado = df_filtrado[df_filtrado["MODEL_PREDICTION"] == 1]
        elif "MODEL_PREDICTION = 0" in pred_sel:
            df_filtrado = df_filtrado[df_filtrado["MODEL_PREDICTION"] == 0]

    hay_filtros = (ruta_sel != "Todas las rutas" or depto_sel != "Todos los departamentos" or nivel_sel != "Todos los niveles" or pred_sel != "Todos los estados")

    # 3. Procesamiento Geoespacial Robusto (LineString, MultiLineString, GeometryCollection)
    lineas = []
    geometrias_procesadas = 0
    geometrias_omitidas = 0

    if not df_filtrado.empty and "GEOJSON" in df_filtrado.columns:
        for _, row in df_filtrado.iterrows():
            raw_geo = row.get("GEOJSON")
            score_val = float(row.get("RISK_SCORE", 0.0) or 0.0)
            pred_val = int(row.get("MODEL_PREDICTION", 0) or 0)

            props = {
                "id": str(row.get("ID_TRAMO", "")),
                "ruta": str(row.get("RUTA_JOIN", "")),
                "depto": str(row.get("DEPARTAMENTO", "")),
                "long_km": f"{float(row.get('LONGITUD_KM', 0.0) or 0.0):.2f}",
                "score": f"{score_val:.4f}",
                "pred": "Afectación (1)" if pred_val == 1 else "Sin afectación (0)",
                "RISK_SCORE": score_val,
            }

            sub_paths, proc, omit = parse_geojson_to_paths(raw_geo, props)
            lineas.extend(sub_paths)
            geometrias_procesadas += proc
            geometrias_omitidas += omit

    paths_generados = len(lineas)

    # Telemetría de verificación en consola y UI
    print(f"[MAPA_RIESGO] BigQuery: {registros_recibidos:,} registros | Filtrados: {len(df_filtrado):,} | Geometrías procesadas: {geometrias_procesadas:,} | Paths generados: {paths_generados:,} | Omitidas: {geometrias_omitidas:,}")

    # 4. Banner de Telemetría Informativo
    st.caption(
        f"📊 **Telemetría geoespacial:** {registros_recibidos:,} registros recibidos de BigQuery · "
        f"{len(df_filtrado):,} tramos en vista actual · "
        f"{geometrias_procesadas:,} geometrías procesadas · "
        f"{paths_generados:,} paths vectoriales generados · "
        f"{geometrias_omitidas:,} geometrías no lineales u omitidas"
    )

    # 5. Layout: Mapa Principal + Resumen de la Red
    col_mapa, col_resumen = st.columns([3, 1.4])

    with col_mapa:
        titulo_banner = f"Filtros aplicados ({len(df_filtrado):,} tramos · {paths_generados:,} paths)" if hay_filtros and not df_filtrado.empty else f"Red Vial Nacional ({paths_generados:,} paths trazados)"
        sub_banner = "Mostrando tramos según filtros seleccionados" if hay_filtros and not df_filtrado.empty else f"Perú · {len(df_tramos):,} tramos analizados en BigQuery"

        render_html(
            f"""
            <div style="background: #FFFFFF; border: 1px solid #E2E8F0; border-radius: 12px 12px 0 0; padding: 14px 20px;">
                <div style="font-weight: 700; font-size: 0.95rem; color: #1A202C;">{titulo_banner}</div>
                <div style="font-size: 0.73rem; color: #718096;">{sub_banner}</div>
            </div>
            """
        )

        layer_vias = pdk.Layer(
            "PathLayer",
            data=lineas,
            get_path="path",
            get_color="color",
            width_min_pixels=2,
            width_max_pixels=5,
            pickable=True,
        )

        view_state = pdk.ViewState(
            latitude=-9.6,
            longitude=-75.1,
            zoom=4.9,
            pitch=0,
        )

        st.pydeck_chart(
            pdk.Deck(
                layers=[layer_vias],
                initial_view_state=view_state,
                map_style="light",
                tooltip={
                    "html": "<b>ID:</b> {id}<br/>"
                            "<b>Ruta:</b> {ruta} | <b>Depto:</b> {depto}<br/>"
                            "<b>Longitud:</b> {long_km} km<br/>"
                            "<b>Score relativo:</b> {score}<br/>"
                            "<b>Predicción:</b> {pred}",
                    "style": {"backgroundColor": "#0E3321", "color": "#FFFFFF", "fontSize": "12px", "borderRadius": "6px", "padding": "8px 12px"}
                },
            ),
            use_container_width=True,
        )

        render_html(
            """
            <div style="background: #FFFFFF; border: 1px solid #E2E8F0; border-top: none; border-radius: 0 0 12px 12px; padding: 12px 20px;">
                <div style="display: flex; gap: 20px; align-items: center; font-size: 0.74rem; color: #718096;">
                    <span style="font-weight: 700; color: #2D3748;">SCORE RELATIVO</span>
                    <span style="display: flex; align-items: center; gap: 4px;"><span style="color: #48BB78; font-weight: 800;">━</span> Menor (< 0.3)</span>
                    <span style="display: flex; align-items: center; gap: 4px;"><span style="color: #F6AD55; font-weight: 800;">━</span> Intermedio (0.3 a 0.6)</span>
                    <span style="display: flex; align-items: center; gap: 4px;"><span style="color: #E53E3E; font-weight: 800;">━</span> Mayor (> 0.6)</span>
                </div>
            </div>
            """
        )

    with col_resumen:
        kpis = obtener_kpis_globales()
        cant_tramos = len(df_filtrado) if (hay_filtros and not df_filtrado.empty) else kpis["total_tramos"]
        avg_score = float(df_filtrado["RISK_SCORE"].mean()) if (hay_filtrado := (hay_filtros and not df_filtrado.empty and "RISK_SCORE" in df_filtrado.columns)) else kpis["risk_score_promedio"]
        cant_pred = int(df_filtrado[df_filtrado["MODEL_PREDICTION"] == 1].shape[0]) if hay_filtrado else kpis["tramos_prediccion"]
        filtro_pill = "FILTROS APLICADOS" if hay_filtros else "SIN FILTROS APLICADOS"

        render_html(
            f"""
            <div style="background: #FFFFFF; border: 1px solid #E2E8F0; border-radius: 12px; padding: 20px;">
                <div style="font-weight: 700; font-size: 0.95rem; color: #1A202C; margin-bottom: 8px;">Resumen de la red</div>
                <div style="margin-bottom: 16px;">
                    <span style="background: #E8F5E9; color: #1B5E39; font-size: 0.68rem; font-weight: 800; padding: 3px 8px; border-radius: 4px;">
                        {filtro_pill}
                    </span>
                </div>

                <div style="margin-bottom: 20px;">
                    <div style="font-size: 2.1rem; font-weight: 800; color: #1A202C; line-height: 1;">{cant_tramos:,}</div>
                    <div style="font-size: 0.73rem; color: #718096; margin-top: 4px;">tramos en el conjunto analizado</div>
                </div>

                <div style="margin-bottom: 20px;">
                    <div style="font-size: 0.70rem; font-weight: 700; color: #718096; text-transform: uppercase;">RISK_SCORE PROMEDIO</div>
                    <div style="font-size: 1.8rem; font-weight: 800; color: #1B5E39; margin: 4px 0;">{avg_score:.4f}</div>
                    <div style="background: #EDF2F7; border-radius: 4px; height: 7px; overflow: hidden; margin-bottom: 4px;">
                        <div style="width: {int(min(avg_score*100, 100))}%; background: #2E8540; height: 100%;"></div>
                    </div>
                    <div style="display: flex; justify-content: space-between; font-size: 0.65rem; color: #A0AEC0;">
                        <span>Menor exposición</span>
                        <span>Mayor exposición</span>
                    </div>
                </div>

                <div style="margin-bottom: 20px;">
                    <div style="font-size: 0.70rem; font-weight: 700; color: #718096; text-transform: uppercase;">PREDICCIÓN DEL MODELO</div>
                    <div style="font-size: 1.8rem; font-weight: 800; color: #1A202C; margin: 4px 0;">{cant_pred:,}</div>
                    <div style="font-size: 0.73rem; color: #718096;">tramos con posible afectación</div>
                </div>

                <div style="background: #F8F9FA; border: 1px solid #E2E8F0; border-radius: 8px; padding: 14px;">
                    <div style="font-weight: 700; font-size: 0.82rem; color: #2D3748; margin-bottom: 4px;">Explora cada tramo</div>
                    <div style="font-size: 0.72rem; color: #718096; line-height: 1.4;">
                        Posiciona el cursor sobre el trazado para consultar su ID, corredor, longitud y score de riesgo estimado.
                    </div>
                    <div style="margin-top: 8px; font-size: 0.70rem; font-weight: 700; color: #2E8540;">
                        Score relativo ≠ probabilidad calibrada
                    </div>
                </div>
            </div>
            """
        )

    render_disclaimer(
        "La gradación representa score relativo de riesgo estimado. "
        "La predicción del modelo (MODEL_PREDICTION = 1) constituye una señal de priorización operativa, no una confirmación en tiempo real."
    )
