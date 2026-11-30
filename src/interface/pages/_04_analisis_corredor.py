"""_04_analisis_corredor.py

Página de Análisis por Corredor Vial.
Consume la vista analítica `vw_resumen_corredores` de BigQuery.
Muestra ranking, gráfico de barras comparativo frente al promedio global y ficha ejecutiva.
Utiliza render_html para evitar que la indentación Markdown genere código crudo.
"""

import streamlit as st
import plotly.graph_objects as go
from src.interface.services.bigquery_service import (
    obtener_resumen_corredores,
    obtener_kpis_globales,
)
from src.interface.components.components import (
    render_section_label,
    render_disclaimer,
    render_html,
)


def render():
    render_section_label("INTELIGENCIA LOGÍSTICA")
    st.markdown("<h2 style='color: #1A202C; font-weight: 800; margin-top: 0;'>Análisis por corredor</h2>", unsafe_allow_html=True)
    st.markdown("<p style='color: #718096; font-size: 0.90rem; margin-top: -8px;'>Identifica los corredores con mayor score relativo de riesgo estimado.</p>", unsafe_allow_html=True)
    st.markdown("<div style='height: 12px;'></div>", unsafe_allow_html=True)

    # 1. Controles Superiores
    render_html("<div style='background: #FFFFFF; border: 1px solid #E2E8F0; border-radius: 12px; padding: 16px 20px; margin-bottom: 20px;'>")
    c1, c2, c3 = st.columns([2, 2, 2])

    with c1:
        st.markdown("<div style='font-size: 0.70rem; font-weight: 700; color: #718096; margin-bottom: 4px;'>VISTA</div>", unsafe_allow_html=True)
        vista = st.selectbox("Vista", ["Top 5 · mayor score promedio", "Top 10 · mayor score promedio", "Top 20 · mayor score promedio"], label_visibility="collapsed")

    with c2:
        st.markdown("<div style='font-size: 0.70rem; font-weight: 700; color: #718096; margin-bottom: 4px;'>COBERTURA</div>", unsafe_allow_html=True)
        st.markdown("<div style='font-size: 0.88rem; font-weight: 600; color: #2D3748; padding-top: 6px;'>Red Vial Nacional · Perú</div>", unsafe_allow_html=True)

    kpis = obtener_kpis_globales()
    with c3:
        render_html(
            f"""
            <div style="background: #E8F5E9; padding: 8px 16px; border-radius: 8px; text-align: center; margin-top: 6px;">
                <span style="font-size: 0.80rem; font-weight: 700; color: #1B5E39;">
                    Score promedio global: {kpis['risk_score_promedio']:.4f}
                </span>
            </div>
            """
        )
    render_html("</div>")

    limite = 5
    if "Top 10" in vista:
        limite = 10
    elif "Top 20" in vista:
        limite = 20

    df_corredores = obtener_resumen_corredores(limite=limite)

    # 2. Gráfico Horizontal + Tarjeta Ejecutiva
    col_chart, col_exec = st.columns([3, 1.6])

    with col_chart:
        render_html(
            """
            <div style="background: #FFFFFF; border: 1px solid #E2E8F0; border-radius: 12px 12px 0 0; padding: 16px 20px;">
                <div style="font-weight: 700; font-size: 1rem; color: #1A202C;">Corredores con mayor riesgo estimado</div>
                <div style="font-size: 0.74rem; color: #718096;">RISK_SCORE promedio por código de ruta</div>
            </div>
            """
        )

        df_sorted = df_corredores.sort_values("RISK_SCORE_PROMEDIO", ascending=True)

        colores = []
        for score in df_sorted["RISK_SCORE_PROMEDIO"]:
            if score > 0.60:
                colores.append("#E53E3E")  # Rojo (> 0.6)
            elif score >= 0.30:
                colores.append("#F6AD55")  # Naranja (0.3 a 0.6)
            else:
                colores.append("#48BB78")  # Verde (< 0.3)

        fig = go.Figure()
        fig.add_trace(
            go.Bar(
                y=df_sorted["RUTA_JOIN"],
                x=df_sorted["RISK_SCORE_PROMEDIO"],
                orientation="h",
                marker=dict(color=colores, cornerradius=4),
                text=[f"{s:.4f}" for s in df_sorted["RISK_SCORE_PROMEDIO"]],
                textposition="outside",
                textfont=dict(size=12, color="#1A202C", family="sans-serif"),
                cliponaxis=False,
            )
        )

        fig.add_vline(
            x=kpis["risk_score_promedio"],
            line_dash="dash",
            line_color="#718096",
            line_width=1.5,
            annotation_text=f"Promedio global {kpis['risk_score_promedio']:.4f}",
            annotation_position="top",
            annotation_font=dict(size=11, color="#718096"),
        )

        fig.update_layout(
            height=340,
            margin=dict(l=20, r=60, t=30, b=20),
            xaxis=dict(range=[0, 1.0], dtick=0.25, showgrid=True, gridcolor="#EDF2F7", zeroline=False),
            yaxis=dict(showgrid=False, tickfont=dict(size=12, color="#2D3748", weight=600)),
            plot_bgcolor="#FFFFFF",
            paper_bgcolor="#FFFFFF",
        )

        st.plotly_chart(fig, use_container_width=True)

    with col_exec:
        top1 = df_corredores.iloc[0] if not df_corredores.empty else {"RUTA_JOIN": "PE30A", "RISK_SCORE_PROMEDIO": 0.7861}
        ruta_top = top1["RUTA_JOIN"]
        score_top = float(top1["RISK_SCORE_PROMEDIO"])

        render_html(
            f"""
            <div style="background: #0E3321; border-radius: 12px; padding: 24px; color: #FFFFFF; height: 100%;">
                <div style="font-size: 0.68rem; font-weight: 800; text-transform: uppercase; letter-spacing: 0.1em; color: #68D391; margin-bottom: 12px;">
                    LECTURA EJECUTIVA
                </div>
                <div style="font-size: 2.2rem; font-weight: 900; color: #FFFFFF; margin-bottom: 2px;">
                    {ruta_top}
                </div>
                <div style="font-size: 0.82rem; color: #CBD5E0; margin-bottom: 20px;">
                    Mayor score promedio en el ranking presentado
                </div>
                <div style="font-size: 2.4rem; font-weight: 900; color: #F6AD55; line-height: 1; margin-bottom: 4px;">
                    {score_top:.4f}
                </div>
                <div style="font-size: 0.72rem; color: #A0AEC0; margin-bottom: 16px;">
                    Score relativo de riesgo estimado
                </div>
                <div style="font-size: 0.78rem; color: #E2E8F0; line-height: 1.5;">
                    Prioriza la revisión del corredor junto con las condiciones operativas y las fuentes oficiales disponibles.
                </div>
                <div style="margin-top: 16px; font-size: 0.70rem; color: #A0AEC0;">
                    No equivale a una probabilidad de incidente.
                </div>
            </div>
            """
        )

    st.markdown("<div style='height: 16px;'></div>", unsafe_allow_html=True)

    # 3. Tabla Detalle del Ranking
    st.markdown(
        f"""
        <div style="display: flex; justify-content: space-between; align-items: center; margin-bottom: 8px;">
            <div style="font-weight: 700; font-size: 0.98rem; color: #1A202C;">Detalle del ranking</div>
            <div style="font-size: 0.74rem; color: #718096;">{len(df_corredores)} corredores analizados</div>
        </div>
        """,
        unsafe_allow_html=True,
    )

    df_tabla = df_corredores.copy()
    df_tabla.insert(0, "POSICIÓN", [f"0{i+1}" if i < 9 else str(i+1) for i in range(len(df_tabla))])
    df_tabla["REFERENCIA GLOBAL"] = f"{kpis['risk_score_promedio']:.4f}"
    df_tabla["LECTURA"] = df_tabla["RISK_SCORE_PROMEDIO"].apply(
        lambda x: "Por encima del promedio" if x > kpis["risk_score_promedio"] else "Por debajo del promedio"
    )

    df_tabla = df_tabla.rename(columns={
        "RUTA_JOIN": "RUTA VIAL",
        "RISK_SCORE_PROMEDIO": "SCORE PROMEDIO",
        "RISK_SCORE_MAXIMO": "SCORE MÁXIMO",
        "TOTAL_TRAMOS": "TRAMOS",
        "DISTANCIA_TOTAL_KM": "DISTANCIA KM",
        "TRAMOS_PREDICCION_AFECTACION": "TRAMOS AFECT.",
        "PCT_TRAMOS_PREDICCION_AFECTACION": "% AFECTACIÓN",
    })

    st.dataframe(
        df_tabla[[
            "POSICIÓN", "RUTA VIAL", "SCORE PROMEDIO", "REFERENCIA GLOBAL",
            "LECTURA", "TRAMOS", "DISTANCIA KM", "SCORE MÁXIMO", "% AFECTACIÓN"
        ]],
        use_container_width=True,
        hide_index=True,
    )

    render_disclaimer(
        "La priorización por corredor complementa el análisis por tramo; no reemplaza la evaluación operativa de una ruta."
    )
