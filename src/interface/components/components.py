"""components.py

Componentes reutilizables de UI para Ransa Analytics.
Incluye barra lateral, barra de navegación superior, tarjetas KPI y pies de página.
Asegura renderizado HTML seguro sin conversión accidental a bloques de código Markdown.
"""

import textwrap
import streamlit as st


def render_html(html_str: str):
    """Renderiza HTML limpio eliminando indentaciones accidentales que Markdown interpreta como código."""
    clean = textwrap.dedent(html_str).strip()
    if hasattr(st, "html"):
        st.html(clean)
    else:
        st.markdown(clean, unsafe_allow_html=True)


def render_sidebar():
    """Renderiza el sidebar corporativo oscuro alineado con el prototipo Figma."""
    with st.sidebar:
        render_html(
            """
            <div style="padding: 10px 0 16px 0;">
                <div style="display: flex; align-items: center; gap: 8px;">
                    <span style="font-size: 2.2rem; font-weight: 900; color: #FFFFFF; letter-spacing: -0.03em; line-height: 1;">ransa</span>
                </div>
                <div style="width: 24px; height: 3px; background-color: #2E8540; margin-top: 6px; border-radius: 2px;"></div>
                <div style="font-size: 0.72rem; font-weight: 700; color: #A0AEC0; letter-spacing: 0.12em; text-transform: uppercase; margin-top: 12px;">
                    INTELIGENCIA VIAL
                </div>
            </div>
            """
        )

        st.markdown("<hr style='border-color: rgba(255,255,255,0.1); margin: 8px 0 16px 0;'/>", unsafe_allow_html=True)

        opciones = [
            "Inicio / Resumen",
            "Planificar ruta",
            "Mapa de riesgo",
            "Análisis por corredor",
            "Detalle de tramos",
            "Información del modelo",
        ]

        pagina_seleccionada = st.radio(
            "Navegación",
            opciones,
            index=0,
            label_visibility="collapsed",
        )

        st.markdown("<hr style='border-color: rgba(255,255,255,0.1); margin: 24px 0 16px 0;'/>", unsafe_allow_html=True)

        render_html(
            """
            <div style="padding: 4px 0;">
                <div style="font-size: 0.76rem; font-weight: 700; color: #E2E8F0;">RANSA COMERCIAL S.A.</div>
                <div style="font-size: 0.72rem; color: #A0AEC0;">Transporte y Logística</div>
            </div>
            <div style="margin-top: 14px; padding: 10px 12px; background: rgba(255,255,255,0.05); border-radius: 8px; border: 1px solid rgba(255,255,255,0.08);">
                <div style="font-size: 0.72rem; color: #48BB78; font-weight: 600;">● Entorno académico</div>
                <div style="font-size: 0.68rem; color: #CBD5E0; margin-top: 2px;">Datos históricos · Red Vial Nacional</div>
            </div>
            """
        )

    return pagina_seleccionada


def render_header():
    """Renderiza el banner superior de la aplicación."""
    col1, col2 = st.columns([3, 1.2])
    with col1:
        render_html(
            """
            <div style="display: flex; align-items: baseline; gap: 10px; margin-bottom: 2px;">
                <span style="font-size: 1.15rem; font-weight: 800; color: #1A202C;">Ransa Analytics</span>
                <span style="font-size: 0.88rem; color: #718096; font-weight: 500;">/ Inteligencia de riesgo vial</span>
            </div>
            """
        )
    with col2:
        render_html(
            """
            <div style="text-align: right;">
                <span style="background: #EDF2F7; padding: 4px 12px; border-radius: 16px; font-size: 0.74rem; font-weight: 600; color: #2D3748;">
                    ● Red Vial Nacional
                </span>
                <div style="font-size: 0.70rem; color: #718096; margin-top: 4px;">
                    Transporte y Logística · Vista ejecutiva
                </div>
            </div>
            """
        )
    st.markdown("<hr style='border-color: #E2E8F0; margin: 10px 0 16px 0;'/>", unsafe_allow_html=True)


def render_section_label(text: str):
    """Etiqueta superior de categoría (e.g. INTELIGENCIA LOGÍSTICA / DECISIONES DE RUTA)."""
    render_html(
        f"""
        <p style="color: #2E8540; font-size: 0.72rem; font-weight: 800; text-transform: uppercase; letter-spacing: 0.1em; margin-bottom: 2px;">
            {text}
        </p>
        """
    )


def render_disclaimer(text: str):
    """Pie de página institucional con advertencia de apoyo a decisiones."""
    render_html(
        f"""
        <div style="background: #F8F9FA; border-left: 3px solid #2E8540; border-radius: 4px 8px 8px 4px; padding: 10px 16px; margin-top: 24px;">
            <span style="font-size: 0.75rem; color: #4A5568;">
                ⓘ <b>Apoyo a decisiones:</b> {text}
            </span>
        </div>
        """
    )


def render_kpi_card(title: str, value: str, subtitle: str, color_bar: str = "#2E8540"):
    """Tarjeta KPI estilizada para las vistas ejecutivas."""
    render_html(
        f"""
        <div style="background: #FFFFFF; border: 1px solid #E2E8F0; border-radius: 12px; padding: 20px 22px; box-shadow: 0 1px 3px rgba(0,0,0,0.03); position: relative; overflow: hidden; height: 100%;">
            <div style="position: absolute; top: 0; left: 0; width: 4px; height: 100%; background: {color_bar};"></div>
            <div style="font-size: 0.78rem; font-weight: 600; color: #718096; text-transform: uppercase; letter-spacing: 0.04em;">
                {title}
            </div>
            <div style="font-size: 2.2rem; font-weight: 800; color: #1A202C; margin: 6px 0 2px 0; line-height: 1.1;">
                {value}
            </div>
            <div style="font-size: 0.73rem; color: #A0AEC0;">
                {subtitle}
            </div>
        </div>
        """
    )
