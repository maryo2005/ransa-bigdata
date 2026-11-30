"""app.py

Vista ejecutiva de Ransa Analytics — Inteligencia Vial.
Conectada en vivo a Google BigQuery (`ransa-big-data-2026.ransa_gold_analytics`,
región `southamerica-west1`) utilizando únicamente Plotly (`carto-positron`).
"""

from pathlib import Path
import sys
from typing import Any

import streamlit as st


APP_DIR = Path(__file__).resolve().parent
if str(APP_DIR) not in sys.path:
    sys.path.insert(0, str(APP_DIR))

from components.ui_theme import (  # noqa: E402
    aplicar_estilos_globales,
    render_html,
    renderizar_barra_superior,
)
from components.views import (  # noqa: E402
    render_vista_corredores,
    render_vista_detalle_tramos,
    render_vista_info_modelo,
    render_vista_inicio,
    render_vista_mapa_riesgo,
    render_vista_planificar_ruta,
)
from services.bigquery_service import BigQueryService  # noqa: E402


SECCIONES_MENU = [
    "Inicio / Resumen",
    "Planificar ruta",
    "Mapa de riesgo",
    "Análisis por corredor",
    "Detalle de tramos",
    "Información del modelo",
]

ICONOS_MENU = {
    "Inicio / Resumen": "⊞  Inicio / Resumen",
    "Planificar ruta": "⇄  Planificar ruta",
    "Mapa de riesgo": "🗺  Mapa de riesgo",
    "Análisis por corredor": "📊  Análisis por corredor",
    "Detalle de tramos": "≣  Detalle de tramos",
    "Información del modelo": "◈  Información del modelo",
}


@st.cache_resource
def obtener_servicio_bq() -> BigQueryService:
    return BigQueryService(cache_ttl_seconds=600)


@st.cache_data(ttl=600, show_spinner=False)
def cached_resumen_red() -> dict[str, Any]:
    return obtener_servicio_bq().obtener_resumen_red()


@st.cache_data(ttl=600, show_spinner=False)
def cached_rutas_recomendadas(limite: int = 20) -> list[dict[str, Any]]:
    return obtener_servicio_bq().listar_rutas_recomendadas(limite=limite)


@st.cache_data(ttl=600, show_spinner=False)
def cached_tramos_mapa(
    ruta: str | None = None,
    departamento: str | None = None,
    nivel_riesgo: str | None = None,
    prediccion: int | None = None,
    limite: int = 2000,
) -> list[dict[str, Any]]:
    return obtener_servicio_bq().listar_tramos_mapa(
        ruta=ruta,
        departamento=departamento,
        nivel_riesgo=nivel_riesgo,
        prediccion=prediccion,
        limite=limite,
    )


@st.cache_data(ttl=600, show_spinner=False)
def cached_catalogos_filtros() -> dict[str, list[str]]:
    return obtener_servicio_bq().listar_catalogos_filtros()


@st.cache_data(ttl=600, show_spinner=False)
def cached_detalle_ruta_recomendada() -> list[dict[str, Any]]:
    return obtener_servicio_bq().obtener_detalle_ruta_recomendada()


@st.cache_data(ttl=600, show_spinner=False)
def cached_corredores_riesgo(limite: int = 20) -> list[dict[str, Any]]:
    return obtener_servicio_bq().listar_corredores_riesgo(limite=limite)


@st.cache_data(ttl=600, show_spinner=False)
def cached_indice_tramos(limite: int = 300) -> list[dict[str, Any]]:
    return obtener_servicio_bq().listar_indice_tramos(limite=limite)


@st.cache_data(ttl=600, show_spinner=False)
def cached_tramo_por_id(id_tramo: str | int) -> dict[str, Any] | None:
    return obtener_servicio_bq().obtener_tramo_por_id(id_tramo)


def cambiar_seccion(destino: str) -> None:
    st.session_state["seccion_activa"] = destino


def _limpiar_caches_bigquery() -> None:
    obtener_servicio_bq().limpiar_cache()
    st.cache_data.clear()


def renderizar_sidebar() -> str:
    if (
        "seccion_activa" not in st.session_state
        or st.session_state["seccion_activa"] not in SECCIONES_MENU
    ):
        st.session_state["seccion_activa"] = SECCIONES_MENU[0]

    with st.sidebar:
        render_html("""
        <div style="padding:4px 6px 14px 6px;border-bottom:1px solid #1B4334;margin-bottom:14px;">
        <div style="font-size:1.95rem;font-weight:700;letter-spacing:-0.02em;color:#FFFFFF;line-height:1.05;">ransa</div>
        <div style="font-size:0.68rem;font-weight:600;letter-spacing:0.14em;color:#8FB5A3;margin-top:8px;">INTELIGENCIA VIAL</div>
        </div>
        """)

        st.radio(
            "Navegación",
            options=SECCIONES_MENU,
            key="seccion_activa",
            format_func=lambda s: ICONOS_MENU.get(s, s),
            label_visibility="collapsed",
        )

        render_html('<div style="height:28px;"></div>')
        st.button(
            "↻ Sincronizar datos BigQuery",
            on_click=_limpiar_caches_bigquery,
            width="stretch",
        )

        render_html("""
        <div style="border-top:1px solid #1B4334;margin-top:24px;padding-top:16px;">
        <div style="font-size:0.72rem;font-weight:700;letter-spacing:0.05em;color:#D4E7DD;">RANSA COMERCIAL S.A.</div>
        <div style="font-size:0.78rem;color:#93B5A5;margin-top:3px;margin-bottom:14px;">Transporte y Logística</div>
        <div style="background:#13382B;border:1px solid #215240;border-radius:10px;padding:10px 12px;">
        <div style="font-size:0.76rem;font-weight:600;color:#DCEEE5;"><span style="color:#34D399;">●</span> Entorno académico</div>
        <div style="font-size:0.71rem;color:#8FB5A3;margin-top:2px;">Datos históricos · Perú</div>
        </div>
        </div>
        """)

    return st.session_state["seccion_activa"]


def main() -> None:
    st.set_page_config(
        page_title="Ransa Analytics — Inteligencia Vial",
        layout="wide",
        initial_sidebar_state="expanded",
    )
    aplicar_estilos_globales()
    seccion = renderizar_sidebar()

    main_slot = st.empty()
    with main_slot.container():
        renderizar_barra_superior()

        if seccion == "Inicio / Resumen":
            render_vista_inicio(
                fn_resumen_red=cached_resumen_red,
                fn_tramos_mapa=cached_tramos_mapa,
                fn_corredores=cached_corredores_riesgo,
                ir_a_seccion=cambiar_seccion,
            )
        elif seccion == "Planificar ruta":
            render_vista_planificar_ruta(
                fn_rutas_recomendadas=cached_rutas_recomendadas,
                fn_detalle_ruta=cached_detalle_ruta_recomendada,
            )
        elif seccion == "Mapa de riesgo":
            render_vista_mapa_riesgo(
                fn_resumen_red=cached_resumen_red,
                fn_catalogos=cached_catalogos_filtros,
                fn_tramos_mapa=cached_tramos_mapa,
            )
        elif seccion == "Análisis por corredor":
            render_vista_corredores(
                fn_resumen_red=cached_resumen_red,
                fn_corredores=cached_corredores_riesgo,
            )
        elif seccion == "Detalle de tramos":
            render_vista_detalle_tramos(
                fn_indice_tramos=cached_indice_tramos,
                fn_tramo_por_id=cached_tramo_por_id,
            )
        elif seccion == "Información del modelo":
            render_vista_info_modelo()


if __name__ == "__main__":
    main()
