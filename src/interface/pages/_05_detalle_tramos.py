"""_05_detalle_tramos.py

Página de Detalle de Tramos de la Red Vial.
Permite buscar tramos por su ID_TRAMO, visualizarlos georreferenciados en el mapa
y consultar su ficha técnica con el RISK_SCORE y predicción de afectación.
Utiliza render_html para evitar que la indentación Markdown convierta HTML en código crudo.
"""

import streamlit as st
import pandas as pd
import pydeck as pdk
from src.interface.services.bigquery_service import buscar_tramo
from src.interface.services.geo_parser import get_risk_color
from src.interface.components.components import (
    render_section_label,
    render_disclaimer,
    render_html,
)


def render():
    render_section_label("INTELIGENCIA LOGÍSTICA")
    st.markdown("<h2 style='color: #1A202C; font-weight: 800; margin-top: 0;'>Detalle de tramos</h2>", unsafe_allow_html=True)
    st.markdown("<p style='color: #718096; font-size: 0.90rem; margin-top: -8px;'>Consulta los atributos y la estimación del modelo para cada tramo vial.</p>", unsafe_allow_html=True)
    st.markdown("<div style='height: 12px;'></div>", unsafe_allow_html=True)

    # 1. Buscador Superior
    render_html("<div style='background: #FFFFFF; border: 1px solid #E2E8F0; border-radius: 12px; padding: 16px 20px; margin-bottom: 20px;'>")
    c_input, c_btn = st.columns([3.5, 1])

    with c_input:
        id_buscado = st.text_input(
            "Buscar por ID del tramo",
            value="TR-DEMO-001",
            placeholder="Ingrese el ID_TRAMO (ej: TR-DEMO-001, TR-0001, etc.)",
            label_visibility="collapsed",
            key="input_id_tramo",
        )

    with c_btn:
        btn_buscar = st.button("Buscar tramo", use_container_width=True)

    render_html("</div>")

    # 2. Obtener datos del tramo
    df_tramo = buscar_tramo(id_buscado.strip() if id_buscado else "TR-DEMO-001")

    if df_tramo.empty:
        st.warning(f"No se encontraron registros para el tramo: '{id_buscado}'")
        return

    row = df_tramo.iloc[0]
    id_tramo = str(row.get("ID_TRAMO", id_buscado))
    ruta_val = str(row.get("CODIGO_RUTA", row.get("RUTA_JOIN", "PE-3S")))
    depto_val = str(row.get("DEPARTAMENTO", "Cusco"))
    long_val = float(row.get("LONGITUD_KM", 8.42))
    score_val = float(row.get("RISK_SCORE", 0.7420))
    pred_val = int(row.get("MODEL_PREDICTION", 1))

    # Coordenadas
    lat_i = float(row.get("LAT_INICIO", -14.29199))
    lon_i = float(row.get("LON_INICIO", -71.21986))
    lat_f = float(row.get("LAT_FIN", -14.34159))
    lon_f = float(row.get("LON_FIN", -71.28068))
    lat_c = (lat_i + lat_f) / 2
    lon_c = (lon_i + lon_f) / 2

    # 3. Layout: Mapa del tramo + Ficha Lateral
    col_mapa, col_ficha = st.columns([2.8, 1.8])

    with col_mapa:
        render_html(
            """
            <div style="background: #FFFFFF; border: 1px solid #E2E8F0; border-radius: 12px 12px 0 0; padding: 14px 20px;">
                <div style="font-weight: 700; font-size: 0.95rem; color: #1A202C;">Tramo seleccionado</div>
                <div style="font-size: 0.73rem; color: #718096;">Visualización geoespacial del segmento vial</div>
            </div>
            """
        )

        color_linea = get_risk_color(score_val)

        layer_segmento = pdk.Layer(
            "PathLayer",
            data=[{"path": [[lon_i, lat_i], [lon_f, lat_f]], "color": color_linea}],
            get_path="path",
            get_color="color",
            width_min_pixels=4,
            width_max_pixels=7,
        )

        layer_puntos = pdk.Layer(
            "ScatterplotLayer",
            data=[
                {"name": "Inicio de tramo", "coords": [lon_i, lat_i], "color": [46, 133, 64, 255]},
                {"name": "Fin de tramo", "coords": [lon_f, lat_f], "color": [26, 32, 44, 255]},
            ],
            get_position="coords",
            get_color="color",
            get_radius=3000,
            pickable=True,
        )

        view_tramo = pdk.ViewState(
            latitude=lat_c,
            longitude=lon_c,
            zoom=9.2,
            pitch=0,
        )

        st.pydeck_chart(
            pdk.Deck(
                layers=[layer_segmento, layer_puntos],
                initial_view_state=view_tramo,
                map_style="light",
                tooltip={"text": "{name}"},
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

    with col_ficha:
        pill_pred = "Posible afectación" if pred_val == 1 else "Sin predicción de afectación"
        color_pred = "#DD6B20" if pred_val == 1 else "#2E8540"
        bg_pred = "#FEEBC8" if pred_val == 1 else "#E8F5E9"

        render_html(
            f"""
            <div style="background: #FFFFFF; border: 1px solid #E2E8F0; border-radius: 12px; padding: 22px;">
                <div style="display: flex; justify-content: space-between; align-items: center; margin-bottom: 12px;">
                    <div style="font-weight: 700; font-size: 0.95rem; color: #1A202C;">Detalle del tramo</div>
                    <span style="background: #FEFCBF; color: #975A16; font-size: 0.65rem; font-weight: 800; padding: 2px 8px; border-radius: 4px;">
                        REGISTRO DEL CONJUNTO
                    </span>
                </div>

                <div style="font-size: 1.8rem; font-weight: 900; color: #1A202C; margin-bottom: 2px;">
                    {id_tramo}
                </div>
                <div style="font-size: 0.70rem; color: #718096; margin-bottom: 16px;">
                    ID DEL TRAMO
                </div>

                <div style="border-top: 1px solid #EDF2F7; padding-top: 10px; margin-bottom: 10px;">
                    <div style="font-size: 0.68rem; font-weight: 700; color: #718096;">CÓDIGO DE RUTA</div>
                    <div style="font-size: 0.95rem; font-weight: 700; color: #2D3748;">{ruta_val}</div>
                </div>

                <div style="border-top: 1px solid #EDF2F7; padding-top: 10px; margin-bottom: 10px;">
                    <div style="font-size: 0.68rem; font-weight: 700; color: #718096;">DEPARTAMENTO</div>
                    <div style="font-size: 0.95rem; font-weight: 700; color: #2D3748;">{depto_val}</div>
                </div>

                <div style="border-top: 1px solid #EDF2F7; padding-top: 10px; margin-bottom: 14px;">
                    <div style="font-size: 0.68rem; font-weight: 700; color: #718096;">LONGITUD</div>
                    <div style="font-size: 0.95rem; font-weight: 700; color: #2D3748;">{long_val:.2f} km</div>
                </div>

                <div style="border-top: 1px solid #EDF2F7; padding-top: 12px; margin-bottom: 14px;">
                    <div style="font-size: 0.68rem; font-weight: 700; color: #718096;">RISK_SCORE</div>
                    <div style="display: flex; align-items: baseline; gap: 8px; margin: 4px 0;">
                        <span style="font-size: 1.9rem; font-weight: 900; color: #C05621;">{score_val:.4f}</span>
                        <span style="background: #FEEBC8; color: #975A16; font-size: 0.68rem; font-weight: 700; padding: 2px 6px; border-radius: 4px;">
                            Riesgo estimado
                        </span>
                    </div>
                    <div style="background: #EDF2F7; border-radius: 4px; height: 7px; overflow: hidden; margin-bottom: 4px;">
                        <div style="width: {int(min(score_val*100, 100))}%; background: #DD6B20; height: 100%;"></div>
                    </div>
                    <div style="display: flex; justify-content: space-between; font-size: 0.65rem; color: #A0AEC0;">
                        <span>Menor exposición</span>
                        <span>Mayor exposición</span>
                    </div>
                </div>

                <div style="border-top: 1px solid #EDF2F7; padding-top: 12px; margin-bottom: 14px;">
                    <div style="font-size: 0.68rem; font-weight: 700; color: #718096; margin-bottom: 4px;">PREDICCIÓN DEL MODELO</div>
                    <span style="background: {bg_pred}; color: {color_pred}; font-size: 0.74rem; font-weight: 700; padding: 4px 10px; border-radius: 6px;">
                        {pill_pred}
                    </span>
                    <div style="font-size: 0.74rem; color: #4A5568; margin-top: 6px;">
                        {"Tramo priorizado para revisión" if pred_val == 1 else "Sin señal de afectación"}
                    </div>
                </div>

                <div style="background: #F8F9FA; border: 1px solid #E2E8F0; border-radius: 8px; padding: 12px;">
                    <div style="font-size: 0.70rem; color: #718096; line-height: 1.4;">
                        El score no es una probabilidad calibrada y la predicción no confirma una afectación en tiempo real.
                    </div>
                    <div style="font-size: 0.70rem; font-weight: 700; color: #1B5E39; margin-top: 4px;">
                        Modelo: Random Forest · Spark MLlib
                    </div>
                </div>
            </div>
            """
        )

    st.markdown("<div style='height: 16px;'></div>", unsafe_allow_html=True)

    # 4. Tabla de Atributos del Registro Seleccionado
    st.markdown("<div style='font-weight: 700; font-size: 0.98rem; color: #1A202C; margin-bottom: 8px;'>Atributos del registro seleccionado</div>", unsafe_allow_html=True)

    df_attr = pd.DataFrame([{
        "ID DEL TRAMO": id_tramo,
        "RUTA VIAL": ruta_val,
        "DEPARTAMENTO": depto_val,
        "LONGITUD": f"{long_val:.2f} km",
        "RISK_SCORE": f"{score_val:.4f}",
        "PREDICCIÓN": pred_val,
        "LAT INICIO": lat_i,
        "LON INICIO": lon_i,
        "LAT FIN": lat_f,
        "LON FIN": lon_f,
    }])

    st.dataframe(df_attr, use_container_width=True, hide_index=True)

    render_disclaimer(
        "Los valores de esta ficha corresponden a la salida analítica consolidada en BigQuery. "
        "No sustituyen la evaluación técnica in-situ de la infraestructura vial."
    )
