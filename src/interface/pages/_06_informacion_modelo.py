"""_06_informacion_modelo.py

Página de Información del Modelo y Transparencia Metodológica.
Detalla el modelo Random Forest ganador en Spark MLlib, métricas evaluadas,
pipeline Medallion en Google Cloud y alcance responsable del sistema.
Utiliza render_html para evitar que la indentación Markdown convierta HTML en código crudo.
"""

import streamlit as st
from src.interface.components.components import (
    render_section_label,
    render_disclaimer,
    render_html,
)


def render():
    render_section_label("INTELIGENCIA LOGÍSTICA")
    st.markdown("<h2 style='color: #1A202C; font-weight: 800; margin-top: 0;'>Información del modelo</h2>", unsafe_allow_html=True)
    st.markdown("<p style='color: #718096; font-size: 0.90rem; margin-top: -8px;'>Transparencia sobre los datos, el modelo y el alcance de sus resultados.</p>", unsafe_allow_html=True)
    st.markdown("<div style='height: 12px;'></div>", unsafe_allow_html=True)

    # 1. Bloque de Modelo Definitivo + Métricas de Rendimiento
    col_mod, col_m1, col_m2, col_m3, col_m4 = st.columns([2.4, 1.1, 1.1, 1.1, 1.1])

    with col_mod:
        render_html(
            """
            <div style="background: #0E3321; border-radius: 12px; padding: 22px; color: #FFFFFF; height: 100%;">
                <div style="background: rgba(255,255,255,0.12); padding: 3px 8px; border-radius: 4px; display: inline-block; margin-bottom: 12px;">
                    <span style="font-size: 0.68rem; font-weight: 700; text-transform: uppercase; color: #68D391;">MODELO DEFINITIVO</span>
                </div>
                <div style="font-size: 1.8rem; font-weight: 900; line-height: 1.1; margin-bottom: 4px;">
                    Random Forest
                </div>
                <div style="font-size: 0.80rem; color: #CBD5E0; margin-bottom: 14px;">
                    Entrenado con Apache Spark MLlib
                </div>
                <div style="font-size: 0.74rem; color: #A0AEC0;">
                    Salida del modelo: <b>RISK_SCORE</b>
                </div>
            </div>
            """
        )

    with col_m1:
        render_html(
            """
            <div style="background: #FFFFFF; border: 1px solid #E2E8F0; border-radius: 12px; padding: 18px 16px; text-align: center; height: 100%;">
                <div style="font-size: 0.74rem; font-weight: 700; color: #718096;">PR-AUC</div>
                <div style="font-size: 1.9rem; font-weight: 900; color: #1A202C; margin: 6px 0 2px 0;">0.2221</div>
                <div style="font-size: 0.67rem; color: #A0AEC0;">Área bajo la curva precisión-recall</div>
            </div>
            """
        )

    with col_m2:
        render_html(
            """
            <div style="background: #FFFFFF; border: 1px solid #E2E8F0; border-radius: 12px; padding: 18px 16px; text-align: center; height: 100%;">
                <div style="font-size: 0.74rem; font-weight: 700; color: #718096;">ROC-AUC</div>
                <div style="font-size: 1.9rem; font-weight: 900; color: #1A202C; margin: 6px 0 2px 0;">0.7073</div>
                <div style="font-size: 0.67rem; color: #A0AEC0;">Capacidad de discriminación</div>
            </div>
            """
        )

    with col_m3:
        render_html(
            """
            <div style="background: #FFFFFF; border: 1px solid #E2E8F0; border-radius: 12px; padding: 18px 16px; text-align: center; height: 100%;">
                <div style="font-size: 0.74rem; font-weight: 700; color: #718096;">Recall</div>
                <div style="font-size: 1.9rem; font-weight: 900; color: #1A202C; margin: 6px 0 2px 0;">0.3724</div>
                <div style="font-size: 0.67rem; color: #A0AEC0;">Sensibilidad de detección</div>
            </div>
            """
        )

    with col_m4:
        render_html(
            """
            <div style="background: #FFFFFF; border: 1px solid #E2E8F0; border-radius: 12px; padding: 18px 16px; text-align: center; height: 100%;">
                <div style="font-size: 0.74rem; font-weight: 700; color: #718096;">F1-Score</div>
                <div style="font-size: 1.9rem; font-weight: 900; color: #1A202C; margin: 6px 0 2px 0;">0.2813</div>
                <div style="font-size: 0.67rem; color: #A0AEC0;">Balance (Precisión: 0.2259)</div>
            </div>
            """
        )

    st.markdown("<div style='height: 18px;'></div>", unsafe_allow_html=True)

    # 2. Cómo interpretar el RISK_SCORE (Obligatorio)
    render_html(
        """
        <div style="background: #E8F5E9; border-radius: 12px; padding: 18px 24px; border-left: 4px solid #2E8540; margin-bottom: 20px;">
            <div style="font-weight: 800; font-size: 0.95rem; color: #1B5E39; margin-bottom: 6px;">
                Cómo interpretar el RISK_SCORE
            </div>
            <div style="font-size: 0.90rem; font-style: italic; color: #2E8540; margin-bottom: 6px;">
                "El score generado corresponde a una medida relativa de riesgo estimado utilizada para priorizar tramos. No representa una probabilidad calibrada de afectación ni una certeza en tiempo real."
            </div>
            <div style="font-size: 0.78rem; color: #4A5568;">
                Un score mayor indica mayor riesgo estimado en relación con otros tramos de la Red Vial Nacional. La predicción de afectación (<code>MODEL_PREDICTION = 1</code>) es una señal analítica para priorizar la revisión operativa.
            </div>
        </div>
        """
    )

    # 3. Del dato público a la decisión logística (Pipeline en Google Cloud)
    render_html(
        """
        <div style="background: #FFFFFF; border: 1px solid #E2E8F0; border-radius: 12px; padding: 22px; margin-bottom: 20px;">
            <div style="display: flex; justify-content: space-between; align-items: center; margin-bottom: 18px;">
                <div>
                    <div style="font-weight: 800; font-size: 1rem; color: #1A202C;">Del dato público a la decisión logística</div>
                    <div style="font-size: 0.74rem; color: #718096;">Arquitectura de procesamiento distribuido y consumo analítico</div>
                </div>
                <span style="background: #EDF2F7; color: #2D3748; font-size: 0.70rem; font-weight: 800; padding: 4px 10px; border-radius: 6px;">
                    GOOGLE CLOUD
                </span>
            </div>

            <div style="display: grid; grid-template-columns: repeat(9, 1fr); gap: 8px;">
                <div style="background: #F7FAFC; border: 1px solid #E2E8F0; border-radius: 8px; padding: 10px 6px; text-align: center;">
                    <div style="font-size: 0.65rem; font-weight: 700; color: #718096;">01</div>
                    <div style="font-size: 0.74rem; font-weight: 800; color: #1A202C; margin: 2px 0;">Fuentes</div>
                    <div style="font-size: 0.62rem; color: #A0AEC0;">MTC · OSITRAN<br/>IDEP</div>
                </div>
                <div style="background: #F7FAFC; border: 1px solid #E2E8F0; border-radius: 8px; padding: 10px 6px; text-align: center;">
                    <div style="font-size: 0.65rem; font-weight: 700; color: #718096;">02</div>
                    <div style="font-size: 0.74rem; font-weight: 800; color: #1A202C; margin: 2px 0;">Storage</div>
                    <div style="font-size: 0.62rem; color: #A0AEC0;">Bronze</div>
                </div>
                <div style="background: #F7FAFC; border: 1px solid #E2E8F0; border-radius: 8px; padding: 10px 6px; text-align: center;">
                    <div style="font-size: 0.65rem; font-weight: 700; color: #718096;">03</div>
                    <div style="font-size: 0.74rem; font-weight: 800; color: #1A202C; margin: 2px 0;">Storage</div>
                    <div style="font-size: 0.62rem; color: #A0AEC0;">Silver</div>
                </div>
                <div style="background: #F7FAFC; border: 1px solid #E2E8F0; border-radius: 8px; padding: 10px 6px; text-align: center;">
                    <div style="font-size: 0.65rem; font-weight: 700; color: #718096;">04</div>
                    <div style="font-size: 0.74rem; font-weight: 800; color: #1A202C; margin: 2px 0;">Storage</div>
                    <div style="font-size: 0.62rem; color: #A0AEC0;">Gold</div>
                </div>
                <div style="background: #F7FAFC; border: 1px solid #E2E8F0; border-radius: 8px; padding: 10px 6px; text-align: center;">
                    <div style="font-size: 0.65rem; font-weight: 700; color: #718096;">05</div>
                    <div style="font-size: 0.74rem; font-weight: 800; color: #1A202C; margin: 2px 0;">Dataproc</div>
                    <div style="font-size: 0.62rem; color: #A0AEC0;">PySpark</div>
                </div>
                <div style="background: #0E3321; border-radius: 8px; padding: 10px 6px; text-align: center; color: white;">
                    <div style="font-size: 0.65rem; font-weight: 700; color: #68D391;">06</div>
                    <div style="font-size: 0.74rem; font-weight: 800; color: #FFFFFF; margin: 2px 0;">Machine Learning</div>
                    <div style="font-size: 0.62rem; color: #CBD5E0;">Random Forest</div>
                </div>
                <div style="background: #F7FAFC; border: 1px solid #E2E8F0; border-radius: 8px; padding: 10px 6px; text-align: center;">
                    <div style="font-size: 0.65rem; font-weight: 700; color: #718096;">07</div>
                    <div style="font-size: 0.74rem; font-weight: 800; color: #1A202C; margin: 2px 0;">Optimización</div>
                    <div style="font-size: 0.62rem; color: #A0AEC0;">Dijkstra</div>
                </div>
                <div style="background: #F7FAFC; border: 1px solid #E2E8F0; border-radius: 8px; padding: 10px 6px; text-align: center;">
                    <div style="font-size: 0.65rem; font-weight: 700; color: #718096;">08</div>
                    <div style="font-size: 0.74rem; font-weight: 800; color: #1A202C; margin: 2px 0;">BigQuery</div>
                    <div style="font-size: 0.62rem; color: #A0AEC0;">ransa_gold</div>
                </div>
                <div style="background: #F7FAFC; border: 1px solid #E2E8F0; border-radius: 8px; padding: 10px 6px; text-align: center;">
                    <div style="font-size: 0.65rem; font-weight: 700; color: #718096;">09</div>
                    <div style="font-size: 0.74rem; font-weight: 800; color: #1A202C; margin: 2px 0;">Sistema Web</div>
                    <div style="font-size: 0.62rem; color: #A0AEC0;">Streamlit</div>
                </div>
            </div>

            <div style="display: flex; justify-content: space-between; align-items: center; margin-top: 16px; padding-top: 12px; border-top: 1px solid #EDF2F7; font-size: 0.74rem; color: #718096;">
                <div>Grafo vial: <b>5,637</b> nodos · <b>5,666</b> aristas (80.36 % en componente principal)</div>
                <div style="font-weight: 600; color: #2E8540;">Criterios de ruta: SHORTEST · BALANCED · RISK_PRIORITY</div>
            </div>
        </div>
        """
    )

    # 4. Fuentes Integradas y Alcance Responsable
    col_f, col_a = st.columns(2)

    with col_f:
        render_html(
            """
            <div style="background: #FFFFFF; border: 1px solid #E2E8F0; border-radius: 12px; padding: 22px; height: 100%;">
                <div style="font-weight: 800; font-size: 0.95rem; color: #1A202C; margin-bottom: 2px;">
                    Fuentes e información integrada
                </div>
                <div style="font-size: 0.82rem; font-weight: 800; color: #2E8540; margin-bottom: 14px;">
                    MTC · OSITRAN · IDEP
                </div>
                <div style="display: grid; grid-template-columns: 1fr 1fr; gap: 12px; font-size: 0.78rem; color: #4A5568; line-height: 1.6;">
                    <div>
                        • Red Vial Nacional<br/>
                        • Emergencias e interrupciones<br/>
                        • Accidentes de tránsito
                    </div>
                    <div>
                        • Flujo vehicular en peajes<br/>
                        • Transporte terrestre de carga<br/>
                        • Información geoespacial
                    </div>
                </div>
                <div style="margin-top: 16px; font-size: 0.72rem; color: #718096; border-top: 1px solid #EDF2F7; padding-top: 10px;">
                    Cobertura del análisis: <b>7,058</b> tramos viales del Perú
                </div>
            </div>
            """
        )

    with col_a:
        render_html(
            """
            <div style="background: #FFFFFF; border: 1px solid #E2E8F0; border-radius: 12px; padding: 22px; height: 100%;">
                <div style="font-weight: 800; font-size: 0.95rem; color: #1A202C; margin-bottom: 14px;">
                    Alcance y uso responsable
                </div>
                <div style="display: flex; gap: 12px; margin-bottom: 10px;">
                    <span style="font-size: 0.78rem; font-weight: 800; color: #2E8540;">01</span>
                    <span style="font-size: 0.78rem; color: #4A5568;">Herramienta analítica batch basada en información histórica oficial consolidada.</span>
                </div>
                <div style="display: flex; gap: 12px; margin-bottom: 10px;">
                    <span style="font-size: 0.78rem; font-weight: 800; color: #2E8540;">02</span>
                    <span style="font-size: 0.78rem; color: #4A5568;">No es un dispositivo GPS ni un servicio de alertas o tráfico en tiempo real.</span>
                </div>
                <div style="display: flex; gap: 12px; margin-bottom: 12px;">
                    <span style="font-size: 0.78rem; font-weight: 800; color: #2E8540;">03</span>
                    <span style="font-size: 0.78rem; color: #4A5568;">Complementa el criterio experto del equipo de transporte y planificación logística de Ransa.</span>
                </div>
                <div style="margin-top: 6px; font-size: 0.70rem; color: #A0AEC0; border-top: 1px solid #EDF2F7; padding-top: 8px;">
                    Proyecto académico · Big Data y Analítica de Datos para Ransa Comercial S.A.
                </div>
            </div>
            """
        )

    render_disclaimer(
        "Ransa Comercial S.A. / Inteligencia de riesgo vial · Transparencia del modelo y trazabilidad analítica."
    )
