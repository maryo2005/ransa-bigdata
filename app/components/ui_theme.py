"""ui_theme.py

Sistema de diseño ejecutivo para Ransa Analytics — Inteligencia Vial.
Garantiza CERO HTML crudo en pantalla, elimina elementos fantasma (data-stale)
y fuerza contraste modo claro en todos los widgets aunque el navegador esté en modo oscuro.
"""

import html as html_lib
import streamlit as st


def compact_html(raw: str) -> str:
    """Elimina sangría inicial y líneas vacías para impedir bloques <pre><code> en Markdown."""
    return "\n".join(line.strip() for line in raw.splitlines() if line.strip())


def render_html(raw: str) -> None:
    """Renderiza HTML seguro sin ninguna indentación que dispare código literal en Streamlit."""
    st.markdown(compact_html(raw), unsafe_allow_html=True)


def esc(valor: object) -> str:
    return html_lib.escape("" if valor is None else str(valor))


def aplicar_estilos_globales() -> None:
    css = """
    <style>
    @import url('https://fonts.googleapis.com/css2?family=Inter:wght@400;500;600;700&display=swap');
    :root {
        color-scheme: light !important;
    }
    html, body, [class*="css"] {
        font-family: 'Inter', system-ui, -apple-system, sans-serif;
    }
    /* Eliminar cualquier elemento fantasma / semitransparente de la vista previa durante recargas */
    [data-stale="true"],
    div[data-stale="true"],
    .element-container[data-stale="true"],
    section[data-testid="stSidebar"] [data-stale="true"] {
        display: none !important;
        opacity: 0 !important;
        pointer-events: none !important;
    }
    .stApp,
    [data-testid="stAppViewContainer"],
    section[data-testid="stMain"] {
        background-color: #F6F8F7 !important;
        color: #0F1F18 !important;
    }
    header[data-testid="stHeader"] {
        background: transparent !important;
    }
    .block-container {
        padding-top: 1.15rem !important;
        padding-bottom: 2.2rem !important;
        max-width: 1440px !important;
    }
    /* ================= SIDEBAR VERDE BOSQUE OSCURO (#0D2A1F) ================= */
    section[data-testid="stSidebar"] {
        background-color: #0D2A1F !important;
        border-right: 1px solid #163C2E !important;
    }
    section[data-testid="stSidebar"] * {
        color: #EAF2EE !important;
    }
    section[data-testid="stSidebar"] [data-testid="stRadio"] > label {
        display: none !important;
    }
    section[data-testid="stSidebar"] [role="radiogroup"] {
        gap: 0.35rem !important;
    }
    section[data-testid="stSidebar"] [role="radiogroup"] label {
        background: transparent !important;
        border-radius: 10px !important;
        padding: 0.58rem 0.85rem !important;
        margin: 0 !important;
        transition: background 0.15s ease !important;
        border: 1px solid transparent !important;
        width: 100% !important;
    }
    section[data-testid="stSidebar"] [role="radiogroup"] label:hover {
        background: rgba(255, 255, 255, 0.07) !important;
    }
    section[data-testid="stSidebar"] [role="radiogroup"] label:has(input:checked) {
        background: #1B4636 !important;
        border: 1px solid #2A634D !important;
        font-weight: 600 !important;
    }
    /* Ocultar el círculo rojo nativo del radio en el sidebar */
    section[data-testid="stSidebar"] [role="radiogroup"] label > div:first-child,
    section[data-testid="stSidebar"] [data-baseweb="radio"] > div:first-child {
        display: none !important;
    }
    section[data-testid="stSidebar"] button {
        background-color: #153B2D !important;
        border: 1px solid #255844 !important;
        color: #EAF2EE !important;
        border-radius: 10px !important;
        font-size: 0.80rem !important;
    }
    section[data-testid="stSidebar"] button:hover {
        background-color: #1E4F3D !important;
        border-color: #357A5F !important;
    }
    /* ================= FORZAR ESTILO CLARO EN WIDGETS DEL ÁREA PRINCIPAL ================= */
    section[data-testid="stMain"] label,
    section[data-testid="stMain"] [data-testid="stWidgetLabel"],
    section[data-testid="stMain"] [data-testid="stWidgetLabel"] p,
    section[data-testid="stMain"] .stSelectbox label,
    section[data-testid="stMain"] .stTextInput label,
    section[data-testid="stMain"] .stNumberInput label,
    section[data-testid="stMain"] .stSlider label {
        color: #334B41 !important;
        font-weight: 600 !important;
        font-size: 0.75rem !important;
        letter-spacing: 0.03em !important;
    }
    /* Selectbox cerrado */
    section[data-testid="stMain"] .stSelectbox [data-baseweb="select"] > div,
    section[data-testid="stMain"] [data-baseweb="select"] > div {
        background-color: #FFFFFF !important;
        border: 1px solid #D0DBD5 !important;
        border-radius: 10px !important;
        color: #0F1F18 !important;
    }
    section[data-testid="stMain"] [data-baseweb="select"] span,
    section[data-testid="stMain"] [data-baseweb="select"] div {
        color: #0F1F18 !important;
    }
    section[data-testid="stMain"] [data-baseweb="select"] svg {
        fill: #334B41 !important;
        color: #334B41 !important;
    }
    /* Menú desplegable flotante de BaseWeb (montado en body) */
    div[data-baseweb="popover"],
    div[data-baseweb="popover"] > div,
    div[data-baseweb="menu"],
    ul[role="listbox"],
    ul[data-testid="stSelectboxVirtualDropdown"] {
        background-color: #FFFFFF !important;
        border: 1px solid #D0DBD5 !important;
        border-radius: 10px !important;
        color: #0F1F18 !important;
    }
    li[role="option"] {
        background-color: #FFFFFF !important;
        color: #0F1F18 !important;
    }
    li[role="option"]:hover,
    li[role="option"][aria-selected="true"] {
        background-color: #EAF3EE !important;
        color: #0D2A1F !important;
        font-weight: 600 !important;
    }
    /* TextInput y NumberInput */
    section[data-testid="stMain"] .stTextInput [data-baseweb="input"],
    section[data-testid="stMain"] .stTextInput [data-baseweb="base-input"],
    section[data-testid="stMain"] .stNumberInput [data-baseweb="input"],
    section[data-testid="stMain"] .stNumberInput [data-baseweb="base-input"] {
        background-color: #FFFFFF !important;
        border: 1px solid #D0DBD5 !important;
        border-radius: 10px !important;
        color: #0F1F18 !important;
    }
    section[data-testid="stMain"] input {
        background-color: #FFFFFF !important;
        color: #0F1F18 !important;
        caret-color: #0F1F18 !important;
    }
    section[data-testid="stMain"] input::placeholder {
        color: #7A8D84 !important;
        opacity: 1 !important;
    }
    /* Botones en el área principal (evita botones negros de Dark Mode) */
    section[data-testid="stMain"] .stButton > button,
    section[data-testid="stMain"] button[kind="secondary"] {
        background-color: #FFFFFF !important;
        color: #165B40 !important;
        border: 1px solid #C9D8D0 !important;
        border-radius: 10px !important;
        font-weight: 600 !important;
        font-size: 0.82rem !important;
        box-shadow: 0 1px 2px rgba(13, 42, 31, 0.04) !important;
    }
    section[data-testid="stMain"] .stButton > button p,
    section[data-testid="stMain"] .stButton > button span {
        color: #165B40 !important;
    }
    section[data-testid="stMain"] .stButton > button:hover {
        background-color: #EAF3EE !important;
        border-color: #1E6B4F !important;
        color: #0D2A1F !important;
    }
    /* Slider en verde corporativo */
    section[data-testid="stMain"] [data-testid="stSlider"] [data-baseweb="slider"] div[role="slider"] {
        background-color: #1B6E4E !important;
        border-color: #1B6E4E !important;
    }
    section[data-testid="stMain"] [data-testid="stSliderTickBarMin"],
    section[data-testid="stMain"] [data-testid="stSliderTickBarMax"],
    section[data-testid="stMain"] [data-testid="stThumbValue"] {
        color: #165B40 !important;
        font-weight: 600 !important;
    }
    /* Contenedores con borde suave (#E3E8E5) en lugar del borde oscuro de Dark Mode */
    section[data-testid="stMain"] div[data-testid="stVerticalBlockBorderWrapper"],
    section[data-testid="stMain"] div[data-testid="stHorizontalBlock"] > div > div[style*="border"] {
        background-color: #FFFFFF !important;
        border: 1px solid #E3E8E5 !important;
        border-radius: 14px !important;
    }
    /* ================= TARJETAS EJECUTIVAS ================= */
    .ransa-card {
        background: #FFFFFF;
        border: 1px solid #E3E8E5;
        border-radius: 14px;
        padding: 20px 22px;
        box-shadow: 0 1px 2px rgba(13, 42, 31, 0.03);
    }
    .ransa-card-dark {
        background: #0F3528;
        border: 1px solid #1C4D3B;
        border-radius: 14px;
        padding: 22px 24px;
        color: #FFFFFF;
    }
    .ransa-card-recommended {
        background: #F4FAF7;
        border: 2px solid #1E6B4F;
        border-radius: 14px;
        padding: 20px 22px;
    }
    .ransa-eyebrow {
        font-size: 0.72rem;
        font-weight: 700;
        letter-spacing: 0.08em;
        text-transform: uppercase;
        color: #1F6E50;
        margin-bottom: 4px;
    }
    .ransa-title {
        font-size: 1.82rem;
        font-weight: 700;
        color: #11221B;
        margin: 0 0 4px 0;
        line-height: 1.2;
    }
    .ransa-subtitle {
        font-size: 0.94rem;
        color: #5C6E65;
        margin: 0 0 18px 0;
    }
    .ransa-pill-green {
        display: inline-block;
        background: #E4F2EC;
        color: #165B40;
        font-size: 0.72rem;
        font-weight: 600;
        padding: 4px 10px;
        border-radius: 999px;
        letter-spacing: 0.03em;
    }
    .ransa-pill-dark {
        display: inline-block;
        background: rgba(255, 255, 255, 0.12);
        color: #CBE5D8;
        font-size: 0.70rem;
        font-weight: 600;
        padding: 4px 10px;
        border-radius: 6px;
        letter-spacing: 0.05em;
        text-transform: uppercase;
    }
    .ransa-pill-amber {
        display: inline-block;
        background: #F7EFE4;
        color: #9A5B25;
        font-size: 0.72rem;
        font-weight: 600;
        padding: 4px 10px;
        border-radius: 6px;
    }
    </style>
    """
    render_html(css)


def renderizar_barra_superior() -> None:
    topbar = """
    <div style="display:flex;justify-content:space-between;align-items:center;background:#FFFFFF;border:1px solid #E3E8E5;border-radius:14px;padding:12px 20px;margin-bottom:20px;">
    <div style="display:flex;align-items:center;gap:10px;">
    <span style="font-weight:700;font-size:0.98rem;color:#13251E;">Ransa Analytics</span>
    <span style="color:#B8C4BE;">/</span>
    <span style="font-size:0.90rem;color:#5E7067;">Inteligencia de riesgo vial</span>
    </div>
    <div style="display:flex;align-items:center;gap:18px;">
    <span style="background:#EEF4F1;border:1px solid #DCE6E1;border-radius:999px;padding:5px 13px;font-size:0.80rem;font-weight:500;color:#1D3B2F;">
    <span style="color:#1E7A56;">●</span> Red Vial Nacional
    </span>
    <div style="border-left:1px solid #E3E8E5;padding-left:16px;line-height:1.25;">
    <div style="font-size:0.82rem;font-weight:600;color:#13251E;">Transporte y Logística</div>
    <div style="font-size:0.74rem;color:#6E7F77;">Vista ejecutiva</div>
    </div>
    </div>
    </div>
    """
    render_html(topbar)


def renderizar_encabezado_vista(eyebrow: str, titulo: str, subtitulo: str) -> None:
    bloque = f"""
    <div style="margin-bottom:14px;">
    <div class="ransa-eyebrow">{esc(eyebrow)}</div>
    <div class="ransa-title">{esc(titulo)}</div>
    <div class="ransa-subtitle">{esc(subtitulo)}</div>
    </div>
    """
    render_html(bloque)


def renderizar_leyenda_riesgo() -> None:
    leyenda = """
    <div style="background:#F9FBFA;border-top:1px solid #E3E8E5;padding:10px 16px;border-radius:0 0 12px 12px;margin-top:-8px;">
    <div style="display:flex;flex-wrap:wrap;align-items:center;gap:22px;font-size:0.78rem;color:#475950;">
    <span style="font-weight:600;letter-spacing:0.04em;color:#63756C;">SCORE RELATIVO</span>
    <span><span style="display:inline-block;width:14px;height:3px;background:#5B8C75;vertical-align:middle;margin-right:6px;"></span>Menor (&lt; 0.35)</span>
    <span><span style="display:inline-block;width:14px;height:3px;background:#C58B3B;vertical-align:middle;margin-right:6px;"></span>Intermedio (0.35 – 0.60)</span>
    <span><span style="display:inline-block;width:14px;height:3px;background:#B85D43;vertical-align:middle;margin-right:6px;"></span>Mayor (≥ 0.60)</span>
    </div>
    <div style="font-size:0.73rem;color:#7A8B82;margin-top:4px;">Gradación visual referencial sobre datos reales de BigQuery · herramienta analítica, no apta para navegación en vivo</div>
    </div>
    """
    render_html(leyenda)


def renderizar_pie_pagina(izquierda: str, derecha: str) -> None:
    pie = f"""
    <div style="display:flex;justify-content:space-between;align-items:center;border-top:1px solid #E3E8E5;margin-top:24px;padding-top:12px;font-size:0.76rem;color:#75867E;">
    <span>{esc(izquierda)}</span>
    <span>{esc(derecha)}</span>
    </div>
    """
    render_html(pie)
