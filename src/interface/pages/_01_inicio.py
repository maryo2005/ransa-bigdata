"""_01_inicio.py

Página de Inicio / Resumen de la Red Vial.
Basada en el prototipo Figma de Ransa Analytics.
Utiliza render_html para evitar que la indentación Markdown convierta HTML en bloques de código
y geo_parser para parsear robustamente LineString, MultiLineString y GeometryCollection.
"""

import streamlit as st
import pydeck as pdk
from src.interface.services.bigquery_service import (
    obtener_kpis_globales,
    obtener_top_corredores,
    obtener_tramos_riesgo_mapa,
)
from src.interface.services.geo_parser import parse_geojson_to_paths
from src.interface.components.components import (
    render_section_label,
    render_kpi_card,
    render_disclaimer,
    render_html,
)


def render():
    render_section_label("INTELIGENCIA LOGÍSTICA")
    st.markdown("<h2 style='color: #1A202C; font-weight: 800; margin-top: 0;'>Resumen de la red vial</h2>", unsafe_allow_html=True)
    st.markdown("<p style='color: #718096; font-size: 0.90rem; margin-top: -8px;'>Una mirada integral a la exposición estimada de la Red Vial Nacional.</p>", unsafe_allow_html=True)
    st.markdown("<div style='height: 12px;'></div>", unsafe_allow_html=True)

    # 1. Tarjetas KPI
    kpis = obtener_kpis_globales()
    c1, c2, c3 = st.columns(3)
    with c1:
        render_kpi_card(
            title="Tramos analizados",
            value=f"{kpis['total_tramos']:,}",
            subtitle="Cobertura de la Red Vial Nacional",
            color_bar="#1B5E39",
        )
    with c2:
        render_kpi_card(
            title="Score promedio de riesgo",
            value=f"{kpis['risk_score_promedio']:.4f}",
            subtitle="Medida relativa · no es probabilidad",
            color_bar="#2E8540",
        )
    with c3:
        render_kpi_card(
            title="Tramos con predicción de afectación",
            value=f"{kpis['tramos_prediccion']:,}",
            subtitle="Priorización para revisión operativa (MODEL_PREDICTION = 1)",
            color_bar="#DD6B20",
        )

    st.markdown("<div style='height: 20px;'></div>", unsafe_allow_html=True)

    # 2. Contenido Central: Mapa General + Ranking Lateral
    col_mapa, col_lateral = st.columns([3, 1.8])

    with col_mapa:
        render_html(
            """
            <div style="background: #FFFFFF; border: 1px solid #E2E8F0; border-radius: 12px 12px 0 0; padding: 16px 20px;">
                <div style="display: flex; justify-content: space-between; align-items: center;">
                    <div>
                        <div style="font-weight: 700; font-size: 1rem; color: #1A202C;">Red vial del Perú</div>
                        <div style="font-size: 0.74rem; color: #718096;">7,058 tramos · score relativo de riesgo estimado</div>
                    </div>
                    <span style="font-size: 0.74rem; color: #2E8540; font-weight: 600;">Red Vial Nacional ↗</span>
                </div>
            </div>
            """
        )

        df_tramos = obtener_tramos_riesgo_mapa()
        lineas = []

        if not df_tramos.empty and "GEOJSON" in df_tramos.columns:
            for _, row in df_tramos.iterrows():
                raw_geo = row.get("GEOJSON")
                score_val = float(row.get("RISK_SCORE", 0.0) or 0.0)
                props = {
                    "id": str(row.get("ID_TRAMO", "")),
                    "score": f"{score_val:.4f}",
                    "RISK_SCORE": score_val,
                }
                sub_paths, _, _ = parse_geojson_to_paths(raw_geo, props)
                lineas.extend(sub_paths)

        layer_vias = pdk.Layer(
            "PathLayer",
            data=lineas,
            get_path="path",
            get_color="color",
            width_min_pixels=2,
            width_max_pixels=4,
            pickable=True,
        )

        view_state = pdk.ViewState(
            latitude=-9.6,
            longitude=-75.1,
            zoom=4.8,
            pitch=0,
        )

        st.pydeck_chart(
            pdk.Deck(
                layers=[layer_vias],
                initial_view_state=view_state,
                map_style="light",
                tooltip={"text": "Tramo: {id}\nScore de riesgo: {score}"},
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
                <div style="font-size: 0.67rem; color: #A0AEC0; margin-top: 4px;">
                    Gradación visual referencial · vista esquemática, no apta para navegación
                </div>
            </div>
            """
        )

    with col_lateral:
        # Corredores a priorizar
        top_df = obtener_top_corredores(5)
        filas_html = ""
        for idx, row in top_df.iterrows():
            score_val = float(row["RISK_SCORE_PROMEDIO"])
            score_pct = int(min(score_val * 100, 100))
            color_bar = "#E53E3E" if score_val > 0.6 else ("#F6AD55" if score_val >= 0.3 else "#48BB78")
            filas_html += f"""
            <div style="display: flex; align-items: center; gap: 10px; margin-bottom: 10px;">
                <span style="font-size: 0.74rem; color: #A0AEC0; font-weight: 600; width: 20px;">0{idx+1}</span>
                <span style="font-weight: 700; font-size: 0.84rem; color: #2D3748; width: 65px;">{row['RUTA_JOIN']}</span>
                <div style="flex: 1; background: #EDF2F7; border-radius: 4px; height: 7px; overflow: hidden;">
                    <div style="width: {score_pct}%; background: {color_bar}; height: 100%; border-radius: 4px;"></div>
                </div>
                <span style="font-size: 0.82rem; font-weight: 700; color: #1A202C; width: 50px; text-align: right;">{score_val:.4f}</span>
            </div>
            """

        render_html(
            f"""
            <div style="background: #FFFFFF; border: 1px solid #E2E8F0; border-radius: 12px; padding: 18px 20px; margin-bottom: 16px;">
                <div style="font-weight: 700; font-size: 0.95rem; color: #1A202C;">Corredores a priorizar</div>
                <div style="font-size: 0.73rem; color: #718096; margin-bottom: 14px;">Mayor score promedio de riesgo</div>
                {filas_html}
                <div style="margin-top: 10px; font-size: 0.74rem; font-weight: 600; color: #2E8540;">
                    Explorar análisis por corredor →
                </div>
            </div>
            """
        )

        # Callout Planificación de rutas estilo Figma
        render_html(
            """
            <div style="background: #0E3321; border-radius: 12px; padding: 22px; color: #FFFFFF; margin-bottom: 16px;">
                <div style="font-size: 0.70rem; font-weight: 700; text-transform: uppercase; letter-spacing: 0.08em; color: #68D391; margin-bottom: 8px;">
                    PLANIFICACIÓN DE RUTAS
                </div>
                <div style="font-size: 1.1rem; font-weight: 800; line-height: 1.3; margin-bottom: 8px;">
                    No siempre la ruta más corta es la mejor alternativa.
                </div>
                <div style="font-size: 0.78rem; color: #CBD5E0; margin-bottom: 14px;">
                    Compara distancia y exposición estimada.
                </div>
                <div style="font-size: 0.80rem; font-weight: 700; color: #FFFFFF;">
                    Planificar una ruta →
                </div>
            </div>
            """
        )

        # Resumen del Grafo vial construido
        render_html(
            """
            <div style="background: #FFFFFF; border: 1px solid #E2E8F0; border-radius: 12px; padding: 18px 20px;">
                <div style="font-size: 0.74rem; font-weight: 600; color: #718096; margin-bottom: 6px;">
                    Grafo vial construido
                </div>
                <div style="display: flex; gap: 32px; align-items: baseline;">
                    <div>
                        <span style="font-size: 1.7rem; font-weight: 800; color: #1A202C;">5,637</span>
                        <span style="font-size: 0.76rem; color: #718096; font-weight: 500;"> nodos</span>
                    </div>
                    <div>
                        <span style="font-size: 1.7rem; font-weight: 800; color: #1A202C;">5,666</span>
                        <span style="font-size: 0.76rem; color: #718096; font-weight: 500;"> aristas</span>
                    </div>
                </div>
            </div>
            """
        )

    # 3. Pie de página
    render_disclaimer(
        "Herramienta analítica de apoyo estratégico basada en datos públicos (MTC, OSITRAN, IDEP). "
        "El score de riesgo estimado es una medida relativa y no constituye una predicción en tiempo real."
    )
