"""views.py

Implementación de las 6 vistas ejecutivas de Ransa Analytics — Inteligencia Vial.
Todas las salidas HTML se procesan con render_html() para garantizar cero HTML crudo.
"""

from typing import Any

import plotly.graph_objects as go
import streamlit as st

from components.map_utils import (
    COLOR_RISK_HIGH,
    COLOR_RISK_LOW,
    COLOR_RISK_MEDIUM,
    construir_mapa_comparacion_rutas,
    construir_mapa_detalle_tramo,
    construir_mapa_red_riesgo,
)
from components.ui_theme import (
    esc,
    render_html,
    renderizar_encabezado_vista,
    renderizar_leyenda_riesgo,
    renderizar_pie_pagina,
)
from services.bigquery_service import BigQueryServiceError
from services.route_service import ponderar_alternativas


PLOTLY_CHART_CONFIG = {
    "displaylogo": False,
    "modeBarButtonsToRemove": ["lasso2d", "select2d"],
    "scrollZoom": True,
}

GRAFO_NODOS = 5637
GRAFO_ARISTAS = 5666


def _safe_float(val: Any, default: float = 0.0) -> float:
    try:
        return float(val) if val is not None else default
    except (TypeError, ValueError):
        return default


def _safe_int(val: Any, default: int = 0) -> int:
    try:
        return int(val) if val is not None else default
    except (TypeError, ValueError):
        return default


def mostrar_error_conexion(exc: Exception) -> None:
    detalle = esc(str(exc))
    html_err = f"""
    <div class="ransa-card" style="border-left:4px solid #B85D43;background:#FFFDFC;">
    <div style="font-size:0.76rem;font-weight:700;letter-spacing:0.06em;color:#B85D43;text-transform:uppercase;margin-bottom:6px;">
    Conexión a BigQuery requerida
    </div>
    <div style="font-size:1.05rem;font-weight:700;color:#13251E;margin-bottom:6px;">
    No fue posible consultar ransa-big-data-2026.ransa_gold_analytics (southamerica-west1)
    </div>
    <div style="font-size:0.88rem;color:#4E6057;margin-bottom:10px;">
    Verifique que sus credenciales Application Default Credentials estén activas
    (<code>gcloud auth application-default login</code>) y que su cuenta posea permisos de lectura
    sobre el dataset <code>ransa_gold_analytics</code> en la región <code>southamerica-west1</code>.
    </div>
    <div style="font-size:0.78rem;color:#73847B;background:#F4F6F5;padding:8px 12px;border-radius:8px;">
    Detalle técnico: {detalle}
    </div>
    </div>
    """
    render_html(html_err)


# =========================================================================
# VISTA 1 · INICIO / RESUMEN
# =========================================================================

def render_vista_inicio(
    fn_resumen_red,
    fn_tramos_mapa,
    fn_corredores,
    ir_a_seccion,
) -> None:
    renderizar_encabezado_vista(
        "INTELIGENCIA LOGÍSTICA",
        "Resumen de la red vial",
        "Una mirada integral a la exposición estimada de la Red Vial Nacional.",
    )

    try:
        resumen = fn_resumen_red()
        tramos = fn_tramos_mapa(limite=2000)
        corredores = fn_corredores(limite=5)
    except (BigQueryServiceError, Exception) as exc:
        mostrar_error_conexion(exc)
        return

    total_tramos = _safe_int(resumen.get("total_tramos"), len(tramos))
    score_prom = _safe_float(resumen.get("risk_score_promedio"), 0.3697)
    tramos_afect = _safe_int(resumen.get("tramos_prediccion_afectacion"), 0)

    k1, k2, k3 = st.columns(3)
    with k1:
        render_html(f"""
        <div class="ransa-card">
        <div style="display:flex;justify-content:space-between;align-items:center;margin-bottom:8px;">
        <span style="font-size:0.84rem;color:#5B6D64;font-weight:500;">Tramos analizados</span>
        <span style="width:14px;height:3px;background:#1E6B4F;border-radius:2px;display:inline-block;"></span>
        </div>
        <div style="font-size:2.15rem;font-weight:700;color:#11221B;line-height:1.1;margin-bottom:8px;">{total_tramos:,}</div>
        <div style="font-size:0.78rem;color:#74857C;">Cobertura de la Red Vial Nacional</div>
        </div>
        """)
    with k2:
        render_html(f"""
        <div class="ransa-card">
        <div style="display:flex;justify-content:space-between;align-items:center;margin-bottom:8px;">
        <span style="font-size:0.84rem;color:#5B6D64;font-weight:500;">Score promedio de riesgo</span>
        <span style="width:14px;height:3px;background:#1E6B4F;border-radius:2px;display:inline-block;"></span>
        </div>
        <div style="font-size:2.15rem;font-weight:700;color:#196B4B;line-height:1.1;margin-bottom:8px;">{score_prom:.4f}</div>
        <div style="font-size:0.78rem;color:#74857C;">Medida relativa · no es probabilidad</div>
        </div>
        """)
    with k3:
        render_html(f"""
        <div class="ransa-card">
        <div style="display:flex;justify-content:space-between;align-items:center;margin-bottom:8px;">
        <span style="font-size:0.84rem;color:#5B6D64;font-weight:500;">Tramos con predicción de afectación</span>
        <span style="width:14px;height:3px;background:#B8734B;border-radius:2px;display:inline-block;"></span>
        </div>
        <div style="font-size:2.15rem;font-weight:700;color:#11221B;line-height:1.1;margin-bottom:8px;">{tramos_afect:,}</div>
        <div style="font-size:0.78rem;color:#74857C;">Priorización para revisión operativa</div>
        </div>
        """)

    render_html('<div style="height:16px;"></div>')

    col_mapa, col_der = st.columns([1.85, 1.0], gap="medium")

    with col_mapa:
        with st.container(border=True):
            c_head_l, c_head_r = st.columns([3, 1.2])
            with c_head_l:
                render_html(f"""
                <div style="padding:8px 10px 4px 10px;">
                <div style="font-size:1.02rem;font-weight:700;color:#13251E;">Red vial del Perú</div>
                <div style="font-size:0.78rem;color:#6E8077;">{total_tramos:,} tramos · riesgo estimado</div>
                </div>
                """)
            with c_head_r:
                st.button(
                    "Ver mapa completo ↗",
                    key="btn_ir_mapa",
                    on_click=ir_a_seccion,
                    args=("Mapa de riesgo",),
                    width="stretch",
                )

            fig_red = construir_mapa_red_riesgo(tramos, altura=490, auto_encuadre=False)
            st.plotly_chart(fig_red, width="stretch", theme=None, config=PLOTLY_CHART_CONFIG)
            renderizar_leyenda_riesgo()

    with col_der:
        filas_top = []
        for idx, corr in enumerate(corredores[:5], start=1):
            ruta_nom = esc(corr.get("RUTA_JOIN") or "N/D")
            sc_c = _safe_float(corr.get("RISK_SCORE_PROMEDIO"), 0.0)
            pct_bar = max(6.0, min(100.0, sc_c * 100.0))
            color_bar = "#B8734B" if idx == 1 else "#A3BBAE"
            filas_top.append(f"""
            <div style="display:flex;align-items:center;gap:10px;margin:10px 0;">
            <span style="font-size:0.74rem;color:#83948B;width:18px;">{idx:02d}</span>
            <span style="font-size:0.84rem;font-weight:700;color:#182C23;width:68px;">{ruta_nom}</span>
            <div style="flex:1;height:6px;background:#EAEFEC;border-radius:999px;overflow:hidden;">
            <div style="width:{pct_bar:.1f}%;height:100%;background:{color_bar};border-radius:999px;"></div>
            </div>
            <span style="font-size:0.82rem;font-weight:600;color:#2C3E35;width:52px;text-align:right;">{sc_c:.4f}</span>
            </div>
            """)

        render_html(f"""
        <div class="ransa-card" style="margin-bottom:12px;">
        <div style="font-size:1.04rem;font-weight:700;color:#13251E;">Corredores a priorizar</div>
        <div style="font-size:0.78rem;color:#6E8077;margin-bottom:12px;">Mayor score promedio de riesgo</div>
        {"".join(filas_top)}
        </div>
        """)
        st.button(
            "Explorar análisis por corredor →",
            key="btn_ir_corredores",
            on_click=ir_a_seccion,
            args=("Análisis por corredor",),
            width="stretch",
        )

        render_html("""
        <div class="ransa-card-dark" style="margin-top:12px;margin-bottom:10px;">
        <span class="ransa-pill-dark">PLANIFICACIÓN DE RUTAS</span>
        <div style="font-size:1.22rem;font-weight:700;color:#FFFFFF;line-height:1.3;margin:12px 0 8px 0;">
        No siempre la ruta más corta es la mejor alternativa.
        </div>
        <div style="font-size:0.84rem;color:#BDD6C9;">
        Compara distancia y exposición estimada sobre la red vial nacional.
        </div>
        </div>
        """)
        st.button(
            "Planificar una ruta →",
            key="btn_ir_planificar",
            on_click=ir_a_seccion,
            args=("Planificar ruta",),
            width="stretch",
        )

        render_html(f"""
        <div class="ransa-card" style="margin-top:12px;padding:16px 20px;">
        <div style="font-size:0.78rem;color:#6E8077;margin-bottom:8px;">Grafo vial construido</div>
        <div style="display:flex;align-items:center;justify-content:space-between;">
        <div>
        <span style="font-size:1.45rem;font-weight:700;color:#11221B;">{GRAFO_NODOS:,}</span>
        <span style="font-size:0.80rem;color:#6E8077;margin-left:4px;">nodos</span>
        </div>
        <div style="width:1px;height:28px;background:#E3E8E5;"></div>
        <div>
        <span style="font-size:1.45rem;font-weight:700;color:#11221B;">{GRAFO_ARISTAS:,}</span>
        <span style="font-size:0.80rem;color:#6E8077;margin-left:4px;">aristas</span>
        </div>
        </div>
        </div>
        """)

    renderizar_pie_pagina(
        "Fuentes oficiales: MTC · OSITRAN · IDEP",
        "Información histórica y pública · sin monitoreo en tiempo real",
    )


# =========================================================================
# VISTA 2 · PLANIFICAR RUTA
# =========================================================================

def render_vista_planificar_ruta(
    fn_rutas_recomendadas,
    fn_detalle_ruta,
) -> None:
    renderizar_encabezado_vista(
        "DECISIONES DE RUTA",
        "Planificación de rutas",
        "Compara distancia y exposición estimada para decidir con más contexto.",
    )

    try:
        escenarios_raw = fn_rutas_recomendadas(limite=20)
        segmentos_detalle = fn_detalle_ruta()
    except (BigQueryServiceError, Exception) as exc:
        mostrar_error_conexion(exc)
        return

    if not escenarios_raw:
        st.warning("La vista `vw_comparacion_rutas` no contiene escenarios registrados.")
        return

    origen_val = str(escenarios_raw[0].get("ORIGIN_NODE") or "-14.29199,-71.21986")
    destino_val = str(escenarios_raw[0].get("DESTINATION_NODE") or "-15.14159,-74.98068")

    with st.container(border=True):
        f1, f2, f3 = st.columns([1.35, 1.35, 1.1])
        with f1:
            st.selectbox(
                "ORIGEN",
                options=[f"Nodo de origen · Sur Andino ({origen_val})"],
                index=0,
            )
        with f2:
            st.selectbox(
                "DESTINO",
                options=[f"Nodo de destino · Costa Sur ({destino_val})"],
                index=0,
            )
        with f3:
            alpha = st.slider(
                "Ponderación distancia (α) vs. riesgo (1-α)",
                min_value=0.0,
                max_value=1.0,
                value=0.45,
                step=0.05,
            )

    ponderadas = ponderar_alternativas(escenarios_raw, alpha_distancia=alpha)
    por_nombre = {str(r.get("SCENARIO", "")).upper(): r for r in ponderadas}

    shortest = por_nombre.get("SHORTEST")
    balanced = por_nombre.get("BALANCED")
    risk_prio = por_nombre.get("RISK_PRIORITY")

    col_izq, col_der = st.columns([1.05, 1.85], gap="medium")

    with col_izq:
        render_html("""
        <div style="margin:6px 0 10px 2px;">
        <div style="font-size:1.02rem;font-weight:700;color:#13251E;">Alternativas calculadas</div>
        <div style="font-size:0.78rem;color:#6E8077;">Caso auditado en BigQuery · ponderación dinámica activa</div>
        </div>
        """)

        # 01 SHORTEST
        if shortest:
            s_km = _safe_float(shortest.get("TOTAL_DISTANCE_KM"))
            s_exp = _safe_float(shortest.get("TOTAL_RISK_EXPOSURE"))
            s_seg = _safe_int(shortest.get("N_SEGMENTS"))
            s_opt_badge = (
                '<span class="ransa-pill-green" style="margin-left:6px;">ÓPTIMA CON α ACTUAL</span>'
                if shortest.get("RECOMENDADA")
                else ""
            )
            render_html(f"""
            <div class="ransa-card" style="margin-bottom:12px;">
            <div style="display:flex;justify-content:space-between;align-items:center;margin-bottom:8px;">
            <div><span style="font-size:0.76rem;color:#7C8D84;margin-right:6px;">01</span><span style="font-size:0.98rem;font-weight:700;color:#13251E;">Ruta más corta</span></div>
            <span style="font-size:0.76rem;color:#6E8077;">{s_seg} tramos</span>
            </div>
            <div style="margin-bottom:12px;">
            <span style="background:#EEF0F8;color:#4B448A;font-size:0.70rem;font-weight:700;padding:4px 9px;border-radius:6px;">SHORTEST</span>{s_opt_badge}
            </div>
            <div style="display:flex;gap:28px;align-items:baseline;">
            <div>
            <div style="font-size:1.65rem;font-weight:700;color:#11221B;">{s_km:,.2f} <span style="font-size:0.86rem;font-weight:500;color:#6E8077;">km</span></div>
            <div style="font-size:0.76rem;color:#74857C;">Distancia</div>
            </div>
            <div>
            <div style="font-size:1.35rem;font-weight:600;color:#22352C;">{s_exp:,.2f}</div>
            <div style="font-size:0.76rem;color:#74857C;">Exposición acumulada</div>
            </div>
            </div>
            </div>
            """)

        # 02 BALANCED
        if balanced:
            b_km = _safe_float(balanced.get("TOTAL_DISTANCE_KM"))
            b_exp = _safe_float(balanced.get("TOTAL_RISK_EXPOSURE"))
            b_seg = _safe_int(balanced.get("N_SEGMENTS"))
            b_red = abs(_safe_float(balanced.get("EXPOSURE_REDUCTION_PCT")))
            b_inc = _safe_float(balanced.get("DISTANCE_INCREASE_PCT"))
            render_html(f"""
            <div class="ransa-card-recommended" style="margin-bottom:12px;">
            <div style="display:flex;justify-content:space-between;align-items:center;margin-bottom:8px;">
            <div><span style="font-size:0.76rem;color:#1E6B4F;font-weight:600;margin-right:6px;">02</span><span style="font-size:0.98rem;font-weight:700;color:#11221B;">Ruta recomendada</span></div>
            <span style="font-size:0.76rem;color:#4E665B;">{b_seg} tramos</span>
            </div>
            <div style="margin-bottom:12px;">
            <span class="ransa-pill-green">BALANCED · RECOMENDADA</span>
            </div>
            <div style="display:flex;gap:28px;align-items:baseline;margin-bottom:14px;">
            <div>
            <div style="font-size:1.65rem;font-weight:700;color:#11221B;">{b_km:,.2f} <span style="font-size:0.86rem;font-weight:500;color:#5E7268;">km</span></div>
            <div style="font-size:0.76rem;color:#5E7268;">Distancia</div>
            </div>
            <div>
            <div style="font-size:1.35rem;font-weight:600;color:#1E352B;">{b_exp:,.2f}</div>
            <div style="font-size:0.76rem;color:#5E7268;">Exposición acumulada</div>
            </div>
            </div>
            <div style="border-top:1px solid #CFE3DA;padding-top:12px;">
            <div style="font-size:1.55rem;font-weight:700;color:#17694A;line-height:1.15;">↘ {b_red:.2f} %</div>
            <div style="font-size:0.84rem;font-weight:600;color:#17694A;margin-top:2px;">menos exposición al riesgo</div>
            <div style="font-size:0.76rem;color:#62776D;margin-top:2px;">a cambio de {b_inc:.2f} % más distancia (Costo α={alpha:.2f}: {balanced.get('COSTO_DINAMICO', 0.0):.4f})</div>
            </div>
            </div>
            """)

        # 03 RISK PRIORITY
        if risk_prio and risk_prio.get("TOTAL_DISTANCE_KM") is not None:
            r_km = _safe_float(risk_prio.get("TOTAL_DISTANCE_KM"))
            r_exp = _safe_float(risk_prio.get("TOTAL_RISK_EXPOSURE"))
            r_seg = _safe_int(risk_prio.get("N_SEGMENTS"))
            r_red = abs(_safe_float(risk_prio.get("EXPOSURE_REDUCTION_PCT")))
            r_inc = _safe_float(risk_prio.get("DISTANCE_INCREASE_PCT"))
            r_opt = (
                '<span class="ransa-pill-green" style="margin-left:6px;">ÓPTIMA CON α ACTUAL</span>'
                if risk_prio.get("RECOMENDADA")
                else ""
            )
            render_html(f"""
            <div class="ransa-card">
            <div style="display:flex;justify-content:space-between;align-items:center;margin-bottom:8px;">
            <div><span style="font-size:0.76rem;color:#7C8D84;margin-right:6px;">03</span><span style="font-size:0.98rem;font-weight:700;color:#13251E;">Prioridad al riesgo</span></div>
            <span style="font-size:0.76rem;color:#6E8077;">{r_seg} tramos</span>
            </div>
            <div style="margin-bottom:10px;">
            <span style="background:#EFF2F0;color:#465850;font-size:0.70rem;font-weight:700;padding:4px 9px;border-radius:6px;">RISK PRIORITY</span>{r_opt}
            </div>
            <div style="display:flex;gap:28px;align-items:baseline;margin-bottom:8px;">
            <div>
            <div style="font-size:1.45rem;font-weight:700;color:#11221B;">{r_km:,.2f} <span style="font-size:0.82rem;font-weight:500;color:#6E8077;">km</span></div>
            <div style="font-size:0.75rem;color:#74857C;">Distancia (+{r_inc:.2f} %)</div>
            </div>
            <div>
            <div style="font-size:1.25rem;font-weight:600;color:#22352C;">{r_exp:,.2f}</div>
            <div style="font-size:0.75rem;color:#74857C;">Exposición (-{r_red:.2f} %)</div>
            </div>
            </div>
            <div style="font-size:0.76rem;color:#6E8077;">Mayor penalización sobre tramos con alto RISK_SCORE.</div>
            </div>
            """)
        else:
            render_html("""
            <div class="ransa-card">
            <div style="margin-bottom:8px;"><span style="font-size:0.76rem;color:#7C8D84;margin-right:6px;">03</span><span style="font-size:0.98rem;font-weight:700;color:#13251E;">Prioridad al riesgo</span></div>
            <div style="margin-bottom:10px;"><span style="background:#EFF2F0;color:#465850;font-size:0.70rem;font-weight:700;padding:4px 9px;border-radius:6px;">RISK PRIORITY</span></div>
            <div style="font-size:0.82rem;color:#66786F;">Mayor penalización de tramos de alto score en la búsqueda de caminos mínimos.</div>
            </div>
            """)

    with col_der:
        with st.container(border=True):
            escenario_activo = ponderadas[0].get("SCENARIO", "BALANCED")
            render_html(f"""
            <div style="display:flex;justify-content:space-between;align-items:center;padding:8px 12px 4px 12px;">
            <span class="ransa-pill-green">● {esc(escenario_activo)} recomendada (α = {alpha:.2f})</span>
            <span style="font-size:0.76rem;color:#6E8077;">Geometría real BigQuery · southamerica-west1</span>
            </div>
            """)
            fig_comp = construir_mapa_comparacion_rutas(
                segmentos_detalle=segmentos_detalle,
                origen_str=origen_val,
                destino_str=destino_val,
                altura=525,
            )
            st.plotly_chart(fig_comp, width="stretch", theme=None, config=PLOTLY_CHART_CONFIG)

            render_html("""
            <div style="background:#F9FBFA;border-top:1px solid #E3E8E5;padding:10px 16px;border-radius:0 0 12px 12px;margin-top:-8px;">
            <div style="display:flex;flex-wrap:wrap;justify-content:space-between;align-items:center;gap:14px;font-size:0.78rem;color:#42544B;">
            <div style="display:flex;gap:20px;align-items:center;">
            <span><span style="display:inline-block;width:16px;height:3.5px;background:#166534;vertical-align:middle;margin-right:6px;"></span><b>BALANCED</b> · recomendada</span>
            <span><span style="display:inline-block;width:16px;border-top:3px dashed #6D5CAE;vertical-align:middle;margin-right:6px;"></span><b>SHORTEST</b> · menor distancia</span>
            </div>
            <div style="display:flex;gap:14px;align-items:center;color:#63756C;">
            <span>Origen <span style="color:#0D2A1F;">●</span></span>
            <span>Destino <span style="color:#166534;">●</span></span>
            </div>
            </div>
            </div>
            """)

    render_html("""
    <div style="background:#ECF3EF;border:1px solid #D7E5DD;border-radius:10px;padding:10px 16px;margin-top:14px;font-size:0.81rem;color:#355245;">
    ⓘ La alternativa recomendada equilibra distancia y exposición acumulada al riesgo. El sistema no es un GPS ni utiliza condiciones de tránsito en tiempo real.
    </div>
    """)


# =========================================================================
# VISTA 3 · MAPA DE RIESGO
# =========================================================================

def render_vista_mapa_riesgo(
    fn_resumen_red,
    fn_catalogos,
    fn_tramos_mapa,
) -> None:
    renderizar_encabezado_vista(
        "INTELIGENCIA LOGÍSTICA",
        "Mapa de riesgo vial",
        "Explora los tramos y prioriza aquellos que requieren una revisión más detallada.",
    )

    try:
        catalogos = fn_catalogos()
        resumen_global = fn_resumen_red()
    except (BigQueryServiceError, Exception) as exc:
        mostrar_error_conexion(exc)
        return

    opciones_ruta = ["Todas las rutas"] + catalogos.get("rutas", [])
    opciones_dep = ["Todos los departamentos"] + catalogos.get("departamentos", [])
    opciones_nivel = [
        "Todos los niveles",
        "Mayor (≥ 0.60)",
        "Intermedio (0.35 – 0.60)",
        "Menor (< 0.35)",
    ]
    opciones_pred = [
        "Todos los estados",
        "Posible afectación (1)",
        "Sin señal de afectación (0)",
    ]

    with st.container(border=True):
        c1, c2, c3, c4 = st.columns(4)
        with c1:
            sel_ruta = st.selectbox("RUTA VIAL", opciones_ruta, index=0)
        with c2:
            sel_dep = st.selectbox("DEPARTAMENTO", opciones_dep, index=0)
        with c3:
            sel_nivel = st.selectbox("NIVEL / SCORE DE RIESGO", opciones_nivel, index=0)
        with c4:
            sel_pred = st.selectbox("PREDICCIÓN DE AFECTACIÓN", opciones_pred, index=0)

    param_ruta = None if sel_ruta == "Todas las rutas" else sel_ruta
    param_dep = None if sel_dep == "Todos los departamentos" else sel_dep
    mapa_niveles = {
        "Mayor (≥ 0.60)": "ALTO",
        "Intermedio (0.35 – 0.60)": "MEDIO",
        "Menor (< 0.35)": "BAJO",
    }
    param_nivel = mapa_niveles.get(sel_nivel)
    param_pred = (
        1 if sel_pred == "Posible afectación (1)"
        else 0 if sel_pred == "Sin señal de afectación (0)"
        else None
    )
    hay_filtros = any(x is not None for x in (param_ruta, param_dep, param_nivel, param_pred))

    try:
        tramos_filtrados = fn_tramos_mapa(
            ruta=param_ruta,
            departamento=param_dep,
            nivel_riesgo=param_nivel,
            prediccion=param_pred,
            limite=2000,
        )
    except (BigQueryServiceError, Exception) as exc:
        mostrar_error_conexion(exc)
        return

    if hay_filtros:
        n_mostrados = len(tramos_filtrados)
        prom_filtrado = (
            sum(_safe_float(t.get("RISK_SCORE")) for t in tramos_filtrados) / n_mostrados
            if n_mostrados > 0
            else 0.0
        )
        n_pred_pos = sum(1 for t in tramos_filtrados if str(t.get("MODEL_PREDICTION")) == "1")
    else:
        n_mostrados = _safe_int(resumen_global.get("total_tramos"), len(tramos_filtrados))
        prom_filtrado = _safe_float(resumen_global.get("risk_score_promedio"), 0.3697)
        n_pred_pos = _safe_int(resumen_global.get("tramos_prediccion_afectacion"), 0)

    pct_barra = max(4.0, min(100.0, prom_filtrado * 100.0))

    col_m, col_res = st.columns([2.05, 0.95], gap="medium")

    with col_m:
        with st.container(border=True):
            sub_txt = (
                f"Perú · {len(tramos_filtrados):,} tramos filtrados"
                if hay_filtros
                else f"Perú · {n_mostrados:,} tramos analizados (Top {len(tramos_filtrados):,} renderizados)"
            )
            render_html(f"""
            <div style="padding:8px 12px 4px 12px;">
            <div style="font-size:1.02rem;font-weight:700;color:#13251E;">Red Vial Nacional</div>
            <div style="font-size:0.78rem;color:#6E8077;">{esc(sub_txt)}</div>
            </div>
            """)
            fig_mapa = construir_mapa_red_riesgo(
                tramos_filtrados,
                altura=510,
                auto_encuadre=bool(param_ruta or param_dep),
            )
            st.plotly_chart(fig_mapa, width="stretch", theme=None, config=PLOTLY_CHART_CONFIG)
            renderizar_leyenda_riesgo()

    with col_res:
        etiqueta_f = "FILTROS ACTIVOS" if hay_filtros else "SIN FILTROS APLICADOS"
        render_html(f"""
        <div class="ransa-card">
        <div style="font-size:1.08rem;font-weight:700;color:#13251E;margin-bottom:8px;">Resumen de la red</div>
        <span class="ransa-pill-green">{etiqueta_f}</span>
        <div style="margin-top:18px;padding-bottom:16px;border-bottom:1px solid #E8ECEA;">
        <div style="font-size:2.2rem;font-weight:700;color:#11221B;line-height:1.1;">{n_mostrados:,}</div>
        <div style="font-size:0.80rem;color:#6E8077;margin-top:4px;">tramos en el conjunto seleccionado</div>
        </div>
        <div style="margin-top:16px;padding-bottom:16px;border-bottom:1px solid #E8ECEA;">
        <div style="font-size:0.72rem;font-weight:600;letter-spacing:0.05em;color:#6E8077;margin-bottom:4px;">RISK_SCORE PROMEDIO</div>
        <div style="font-size:1.95rem;font-weight:700;color:#17694A;margin-bottom:8px;">{prom_filtrado:.4f}</div>
        <div style="width:100%;height:7px;background:#E8EFEA;border-radius:999px;overflow:hidden;">
        <div style="width:{pct_barra:.1f}%;height:100%;background:#1E7A56;border-radius:999px;"></div>
        </div>
        <div style="display:flex;justify-content:space-between;font-size:0.72rem;color:#7B8C84;margin-top:5px;">
        <span>Menor exposición</span><span>Mayor exposición</span>
        </div>
        </div>
        <div style="margin-top:16px;margin-bottom:16px;">
        <div style="font-size:0.72rem;font-weight:600;letter-spacing:0.05em;color:#6E8077;margin-bottom:4px;">PREDICCIÓN DEL MODELO</div>
        <div style="font-size:1.85rem;font-weight:700;color:#11221B;">{n_pred_pos:,}</div>
        <div style="font-size:0.80rem;color:#6E8077;">tramos con posible afectación</div>
        </div>
        <div style="background:#F5F8F6;border:1px solid #E3EAE6;border-radius:10px;padding:12px 14px;">
        <div style="font-size:0.84rem;font-weight:700;color:#13251E;margin-bottom:4px;">Explora cada tramo</div>
        <div style="font-size:0.77rem;color:#5D6F66;margin-bottom:8px;">
        Posiciona el cursor sobre cualquier línea del mapa para inspeccionar su ID_TRAMO, longitud, score y predicción.
        </div>
        <div style="font-size:0.74rem;font-weight:600;color:#1B6E4E;">Score relativo ≠ probabilidad calibrada</div>
        </div>
        </div>
        """)

    render_html("""
    <div style="background:#ECF3EF;border:1px solid #D7E5DD;border-radius:10px;padding:10px 16px;margin-top:14px;font-size:0.80rem;color:#355245;">
    <b>ⓘ Apoyo a decisiones:</b> La gradación representa riesgo estimado histórico. La predicción es una señal para revisión preventiva, no una certeza de afectación.
    </div>
    """)


# =========================================================================
# VISTA 4 · ANÁLISIS POR CORREDOR
# =========================================================================

def render_vista_corredores(
    fn_resumen_red,
    fn_corredores,
) -> None:
    renderizar_encabezado_vista(
        "INTELIGENCIA LOGÍSTICA",
        "Análisis por corredor",
        "Identifica los corredores con mayor score relativo de riesgo.",
    )

    try:
        resumen = fn_resumen_red()
        corredores_all = fn_corredores(limite=20)
    except (BigQueryServiceError, Exception) as exc:
        mostrar_error_conexion(exc)
        return

    prom_global = _safe_float(resumen.get("risk_score_promedio"), 0.3697)

    with st.container(border=True):
        b1, b2, b3 = st.columns([1.2, 1.5, 1.1])
        with b1:
            opcion_top = st.selectbox(
                "VISTA",
                options=[
                    "Top 5 · mayor score promedio",
                    "Top 10 · mayor score promedio",
                    "Top 15 · mayor score promedio",
                ],
                index=0,
            )
        with b2:
            render_html("""
            <div style="padding-top:6px;">
            <div style="font-size:0.72rem;font-weight:600;color:#74857C;letter-spacing:0.04em;">COBERTURA</div>
            <div style="font-size:0.92rem;font-weight:600;color:#13251E;margin-top:6px;">Red Vial Nacional · Perú</div>
            </div>
            """)
        with b3:
            render_html(f"""
            <div style="display:flex;justify-content:flex-end;align-items:center;height:100%;padding-top:14px;">
            <span class="ransa-pill-green">Score promedio global {prom_global:.4f}</span>
            </div>
            """)

    top_n = 5 if "Top 5" in opcion_top else 10 if "Top 10" in opcion_top else 15
    lista_top = corredores_all[:top_n]

    if not lista_top:
        st.warning("No se encontraron registros en `vw_resumen_corredores`.")
        return

    col_bar, col_exec = st.columns([1.95, 1.0], gap="medium")

    with col_bar:
        with st.container(border=True):
            render_html("""
            <div style="padding:8px 12px 0 12px;">
            <div style="font-size:1.05rem;font-weight:700;color:#13251E;">Corredores con mayor riesgo estimado</div>
            <div style="font-size:0.78rem;color:#6E8077;">RISK_SCORE promedio por código de ruta</div>
            </div>
            """)

            items_inv = list(reversed(lista_top))
            rutas_y = [str(x.get("RUTA_JOIN") or "N/D") for x in items_inv]
            scores_x = [_safe_float(x.get("RISK_SCORE_PROMEDIO")) for x in items_inv]
            colores = [
                "#B8734B" if i == len(items_inv) - 1 else "#A5BDAF"
                for i in range(len(items_inv))
            ]

            fig_h = go.Figure()
            fig_h.add_trace(
                go.Bar(
                    x=scores_x,
                    y=rutas_y,
                    orientation="h",
                    marker={"color": colores, "cornerradius": 5},
                    text=[f"  {v:.4f}" for v in scores_x],
                    textposition="outside",
                    textfont={"size": 12, "color": "#13251E"},
                    hovertemplate=(
                        "<b>%{y}</b><br>RISK_SCORE promedio: <b>%{x:.4f}</b><extra></extra>"
                    ),
                )
            )
            fig_h.add_vline(
                x=prom_global,
                line_width=1.6,
                line_dash="dash",
                line_color="#597367",
                annotation_text=f"Promedio global {prom_global:.4f}",
                annotation_position="top",
                annotation_font={"size": 11, "color": "#26483A"},
                annotation_bgcolor="#EAF2EE",
            )
            altura_graf = max(290, 44 * len(lista_top) + 70)
            fig_h.update_layout(
                height=altura_graf,
                margin={"l": 14, "r": 58, "t": 34, "b": 24},
                paper_bgcolor="#FFFFFF",
                plot_bgcolor="#FFFFFF",
                xaxis={
                    "range": [0.0, 1.02],
                    "tickvals": [0.0, 0.25, 0.50, 0.75, 1.0],
                    "tickformat": ".2f",
                    "gridcolor": "#EEF2F0",
                    "zeroline": False,
                },
                yaxis={"tickfont": {"size": 12, "color": "#13251E"}},
                showlegend=False,
            )
            st.plotly_chart(fig_h, width="stretch", theme=None, config={"displayModeBar": False})

    lider = lista_top[0]
    lider_ruta = esc(lider.get("RUTA_JOIN") or "N/D")
    lider_sc = _safe_float(lider.get("RISK_SCORE_PROMEDIO"))
    lider_tramos = _safe_int(lider.get("TOTAL_TRAMOS"))
    lider_km = _safe_float(lider.get("DISTANCIA_TOTAL_KM"))

    with col_exec:
        render_html(f"""
        <div class="ransa-card-dark" style="height:100%;">
        <span class="ransa-pill-dark">LECTURA EJECUTIVA</span>
        <div style="font-size:2.1rem;font-weight:700;color:#FFFFFF;margin-top:16px;line-height:1.1;">{lider_ruta}</div>
        <div style="font-size:0.96rem;color:#D5E8DE;margin:8px 0 18px 0;">
        Mayor score promedio en el ranking presentado ({lider_tramos} tramos · {lider_km:,.1f} km)
        </div>
        <div style="border-top:1px solid #245743;padding-top:16px;margin-bottom:16px;">
        <div style="font-size:2.15rem;font-weight:700;color:#9BE2C3;line-height:1.1;">{lider_sc:.4f}</div>
        <div style="font-size:0.78rem;color:#B2CFC1;margin-top:4px;">Score relativo de riesgo</div>
        </div>
        <div style="font-size:0.84rem;color:#D5E8DE;line-height:1.45;margin-bottom:14px;">
        Prioriza la revisión preventiva del corredor junto con las condiciones operativas y reportes oficiales disponibles.
        </div>
        <div style="font-size:0.74rem;color:#8FB2A1;">No equivale a una probabilidad calibrada de incidente.</div>
        </div>
        """)

    # Tabla Detalle del ranking
    filas_tabla = []
    for idx, item in enumerate(lista_top, start=1):
        r_cod = esc(item.get("RUTA_JOIN") or "N/D")
        r_sc = _safe_float(item.get("RISK_SCORE_PROMEDIO"))
        r_tr = _safe_int(item.get("TOTAL_TRAMOS"))
        r_km = _safe_float(item.get("DISTANCIA_TOTAL_KM"))
        encima = r_sc >= prom_global
        lectura_txt = "Por encima del promedio" if encima else "Por debajo del promedio"
        color_lec = "#A85D34" if idx == 1 else ("#4D655A" if encima else "#5B8C75")
        filas_tabla.append(f"""
        <tr style="border-bottom:1px solid #EEF2F0;">
        <td style="padding:11px 12px;color:#7B8C84;font-size:0.82rem;">{idx:02d}</td>
        <td style="padding:11px 12px;font-weight:700;color:#13251E;font-size:0.85rem;">{r_cod}</td>
        <td style="padding:11px 12px;color:#4E6057;font-size:0.83rem;">{r_tr:,}</td>
        <td style="padding:11px 12px;color:#4E6057;font-size:0.83rem;">{r_km:,.2f} km</td>
        <td style="padding:11px 12px;font-weight:700;color:#13251E;font-size:0.85rem;">{r_sc:.4f}</td>
        <td style="padding:11px 12px;color:#7B8C84;font-size:0.83rem;">{prom_global:.4f}</td>
        <td style="padding:11px 12px;font-weight:500;color:{color_lec};font-size:0.82rem;">{lectura_txt}</td>
        </tr>
        """)

    render_html(f"""
    <div class="ransa-card" style="margin-top:16px;">
    <div style="display:flex;justify-content:space-between;align-items:center;margin-bottom:12px;">
    <span style="font-size:1.05rem;font-weight:700;color:#13251E;">Detalle del ranking</span>
    <span style="font-size:0.78rem;color:#74857C;">{len(lista_top)} corredores</span>
    </div>
    <div style="overflow-x:auto;">
    <table style="width:100%;border-collapse:collapse;text-align:left;">
    <thead>
    <tr style="background:#F7F9F8;border-bottom:1px solid #E3E8E5;font-size:0.71rem;color:#6E8077;letter-spacing:0.05em;">
    <th style="padding:10px 12px;">POSICIÓN</th>
    <th style="padding:10px 12px;">RUTA VIAL</th>
    <th style="padding:10px 12px;">TRAMOS</th>
    <th style="padding:10px 12px;">DISTANCIA</th>
    <th style="padding:10px 12px;">RISK_SCORE PROMEDIO</th>
    <th style="padding:10px 12px;">REFERENCIA GLOBAL</th>
    <th style="padding:10px 12px;">LECTURA</th>
    </tr>
    </thead>
    <tbody>
    {"".join(filas_tabla)}
    </tbody>
    </table>
    </div>
    </div>
    """)

    renderizar_pie_pagina(
        "La priorización por corredor complementa el análisis por tramo; no reemplaza la evaluación operativa de una ruta.",
        "Fuente: vw_resumen_corredores · BigQuery",
    )


# =========================================================================
# VISTA 5 · DETALLE DE TRAMOS
# =========================================================================

def render_vista_detalle_tramos(
    fn_indice_tramos,
    fn_tramo_por_id,
) -> None:
    renderizar_encabezado_vista(
        "INTELIGENCIA LOGÍSTICA",
        "Detalle de tramos",
        "Consulta los atributos y la estimación del modelo para cada tramo vial.",
    )

    try:
        indice = fn_indice_tramos(limite=300)
    except (BigQueryServiceError, Exception) as exc:
        mostrar_error_conexion(exc)
        return

    if not indice:
        st.warning("No se encontraron tramos disponibles en `vw_tramos_riesgo`.")
        return

    etiquetas_map: dict[str, str] = {}
    lista_etiquetas: list[str] = []
    for row in indice:
        tid = str(row.get("ID_TRAMO"))
        ruta = row.get("CODIGO_RUTA") or row.get("RUTA_JOIN") or "N/D"
        dep = row.get("DEPARTAMENTO") or "N/D"
        sc = _safe_float(row.get("RISK_SCORE"))
        lbl = f"ID {tid} · {ruta} · {dep} (Score {sc:.4f})"
        etiquetas_map[lbl] = tid
        lista_etiquetas.append(lbl)

    with st.container(border=True):
        s1, s2 = st.columns([2.1, 1.1])
        with s1:
            elegido_lbl = st.selectbox(
                "SELECCIONAR TRAMO PRIORIZADO (TOP 300 POR RISK_SCORE)",
                options=lista_etiquetas,
                index=0,
            )
        with s2:
            id_manual = st.text_input(
                "O BUSCAR DIRECTAMENTE POR ID_TRAMO EXACTO",
                value="",
                placeholder="Ej.: ingrese cualquier ID_TRAMO de los 7,058",
            )

    id_consulta = id_manual.strip() if id_manual.strip() else etiquetas_map[elegido_lbl]

    try:
        tramo = fn_tramo_por_id(id_consulta)
    except (BigQueryServiceError, Exception) as exc:
        mostrar_error_conexion(exc)
        return

    if not tramo:
        st.warning(f"No existe ningún tramo con `ID_TRAMO = {id_consulta}` en `vw_tramos_riesgo`.")
        return

    tid_val = esc(tramo.get("ID_TRAMO"))
    cod_ruta = esc(tramo.get("CODIGO_RUTA") or tramo.get("RUTA_JOIN") or "N/D")
    ruta_join = esc(tramo.get("RUTA_JOIN") or cod_ruta)
    dep_val = esc(tramo.get("DEPARTAMENTO") or "N/D")
    km_val = _safe_float(tramo.get("LONGITUD_KM"))
    sc_val = _safe_float(tramo.get("RISK_SCORE"))
    pred_int = _safe_int(tramo.get("MODEL_PREDICTION"))
    mod_name = esc(tramo.get("MODEL_NAME") or "RandomForest")

    pct_sc = max(4.0, min(100.0, sc_val * 100.0))
    color_sc = COLOR_RISK_HIGH if sc_val >= 0.60 else COLOR_RISK_MEDIUM if sc_val >= 0.35 else COLOR_RISK_LOW
    pred_badge = "Posible afectación" if pred_int == 1 else "Sin afectación prevista"
    pred_sub = "Tramo priorizado para revisión preventiva" if pred_int == 1 else "Monitoreo operativo estándar"

    col_izq, col_ficha = st.columns([1.95, 1.0], gap="medium")

    with col_izq:
        with st.container(border=True):
            render_html(f"""
            <div style="display:flex;justify-content:space-between;align-items:center;padding:8px 12px 4px 12px;">
            <div>
            <div style="font-size:1.0rem;font-weight:700;color:#13251E;">Tramo seleccionado · ID {tid_val}</div>
            <div style="font-size:0.77rem;color:#6E8077;">Ruta {cod_ruta} · {dep_val} · Marcadores de inicio/fin (10px)</div>
            </div>
            <span class="ransa-pill-green">Score {sc_val:.4f}</span>
            </div>
            """)
            fig_tr = construir_mapa_detalle_tramo(tramo, altura=410)
            st.plotly_chart(fig_tr, width="stretch", theme=None, config=PLOTLY_CHART_CONFIG)
            renderizar_leyenda_riesgo()

        render_html(f"""
        <div class="ransa-card" style="margin-top:14px;">
        <div style="font-size:1.0rem;font-weight:700;color:#13251E;margin-bottom:12px;">Atributos del registro seleccionado</div>
        <div style="display:grid;grid-template-columns:repeat(4,1fr);gap:16px;">
        <div>
        <div style="font-size:0.70rem;color:#74857C;letter-spacing:0.05em;">ID DEL TRAMO</div>
        <div style="font-size:0.95rem;font-weight:700;color:#13251E;margin-top:4px;">{tid_val}</div>
        </div>
        <div>
        <div style="font-size:0.70rem;color:#74857C;letter-spacing:0.05em;">RUTA VIAL</div>
        <div style="font-size:0.95rem;font-weight:700;color:#13251E;margin-top:4px;">{ruta_join}</div>
        </div>
        <div>
        <div style="font-size:0.70rem;color:#74857C;letter-spacing:0.05em;">DEPARTAMENTO</div>
        <div style="font-size:0.95rem;font-weight:700;color:#13251E;margin-top:4px;">{dep_val}</div>
        </div>
        <div>
        <div style="font-size:0.70rem;color:#74857C;letter-spacing:0.05em;">LONGITUD</div>
        <div style="font-size:0.95rem;font-weight:700;color:#13251E;margin-top:4px;">{km_val:,.2f} km</div>
        </div>
        </div>
        </div>
        """)

    with col_ficha:
        render_html(f"""
        <div class="ransa-card">
        <div style="font-size:1.05rem;font-weight:700;color:#13251E;margin-bottom:10px;">Detalle del tramo</div>
        <span class="ransa-pill-green">REGISTRO BIGQUERY</span>
        <div style="margin-top:14px;padding-bottom:14px;border-bottom:1px solid #E8ECEA;">
        <div style="font-size:1.75rem;font-weight:700;color:#11221B;line-height:1.15;">{tid_val}</div>
        <div style="font-size:0.70rem;color:#74857C;letter-spacing:0.05em;margin-top:4px;">ID DEL TRAMO</div>
        </div>
        <div style="margin-top:14px;">
        <div style="font-size:0.70rem;color:#74857C;letter-spacing:0.05em;">CÓDIGO DE RUTA</div>
        <div style="font-size:0.98rem;font-weight:700;color:#13251E;margin:2px 0 12px 0;">{cod_ruta}</div>
        <div style="font-size:0.70rem;color:#74857C;letter-spacing:0.05em;">DEPARTAMENTO</div>
        <div style="font-size:0.98rem;font-weight:700;color:#13251E;margin:2px 0 12px 0;">{dep_val}</div>
        <div style="font-size:0.70rem;color:#74857C;letter-spacing:0.05em;">LONGITUD</div>
        <div style="font-size:0.98rem;font-weight:700;color:#13251E;margin:2px 0 14px 0;">{km_val:,.2f} km</div>
        </div>
        <div style="border-top:1px solid #E8ECEA;padding-top:14px;margin-bottom:14px;">
        <div style="font-size:0.70rem;color:#74857C;letter-spacing:0.05em;margin-bottom:4px;">RISK_SCORE</div>
        <div style="display:flex;justify-content:space-between;align-items:center;margin-bottom:8px;">
        <span style="font-size:1.85rem;font-weight:700;color:{color_sc};">{sc_val:.4f}</span>
        <span class="ransa-pill-amber">Riesgo estimado</span>
        </div>
        <div style="width:100%;height:7px;background:#ECEFEA;border-radius:999px;overflow:hidden;">
        <div style="width:{pct_sc:.1f}%;height:100%;background:{color_sc};border-radius:999px;"></div>
        </div>
        <div style="display:flex;justify-content:space-between;font-size:0.71rem;color:#7B8C84;margin-top:5px;">
        <span>Menor exposición</span><span>Mayor exposición</span>
        </div>
        </div>
        <div style="border-top:1px solid #E8ECEA;padding-top:14px;margin-bottom:14px;">
        <div style="font-size:0.70rem;color:#74857C;letter-spacing:0.05em;margin-bottom:6px;">PREDICCIÓN DEL MODELO</div>
        <span class="ransa-pill-amber">{pred_badge}</span>
        <div style="font-size:0.83rem;font-weight:600;color:#1E3128;margin-top:8px;">{pred_sub}</div>
        </div>
        <div style="background:#F5F8F6;border:1px solid #E3EAE6;border-radius:10px;padding:12px 14px;">
        <div style="font-size:0.76rem;color:#5D6F66;margin-bottom:6px;">
        El score no es una probabilidad calibrada y la predicción constituye una señal preventiva sobre datos históricos.
        </div>
        <div style="font-size:0.74rem;font-weight:600;color:#1B6E4E;">Modelo: {mod_name} · Spark MLlib</div>
        </div>
        </div>
        """)


# =========================================================================
# VISTA 6 · INFORMACIÓN DEL MODELO
# =========================================================================

def render_vista_info_modelo() -> None:
    renderizar_encabezado_vista(
        "INTELIGENCIA LOGÍSTICA",
        "Información del modelo",
        "Transparencia sobre los datos, el modelo y el alcance de sus resultados.",
    )

    m0, m1, m2, m3, m4 = st.columns([1.45, 1.0, 1.0, 1.0, 1.0], gap="small")

    with m0:
        render_html("""
        <div class="ransa-card-dark" style="height:100%;">
        <span class="ransa-pill-dark">MODELO DEFINITIVO</span>
        <div style="font-size:1.72rem;font-weight:700;color:#FFFFFF;margin:14px 0 4px 0;">Random Forest</div>
        <div style="font-size:0.82rem;color:#B8D3C5;margin-bottom:18px;">Entrenado con Spark MLlib</div>
        <div style="font-size:0.76rem;color:#DCECE3;border-top:1px solid #235340;padding-top:10px;">
        Salida del modelo: <b>RISK_SCORE</b>
        </div>
        </div>
        """)

    tarjetas_metricas = [
        (m1, "PR-AUC", "0.2221", "Área bajo la curva precisión–recall"),
        (m2, "ROC-AUC", "0.7073", "Capacidad de discriminación"),
        (m3, "Recall", "0.3724", "Sensibilidad del modelo"),
        (m4, "F1-Score", "0.2813", "Balance entre precisión y recall"),
    ]
    for col_m, nombre, valor, desc in tarjetas_metricas:
        with col_m:
            render_html(f"""
            <div class="ransa-card" style="height:100%;display:flex;flex-direction:column;justify-content:space-between;">
            <div style="font-size:0.80rem;font-weight:600;color:#66786F;">{nombre}</div>
            <div style="font-size:1.95rem;font-weight:700;color:#11221B;margin:16px 0;">{valor}</div>
            <div style="font-size:0.76rem;color:#788980;line-height:1.35;">{desc}</div>
            </div>
            """)

    render_html("""
    <div style="background:#E8F3ED;border:1px solid #CFE3D8;border-radius:14px;padding:18px 22px;margin:16px 0;">
    <div style="font-size:0.95rem;font-weight:700;color:#17694A;margin-bottom:6px;">Cómo interpretar el RISK_SCORE</div>
    <div style="font-size:0.92rem;font-weight:600;color:#13251E;margin-bottom:4px;">
    “El score generado corresponde a una medida relativa de riesgo y no representa una probabilidad calibrada de afectación.”
    </div>
    <div style="font-size:0.80rem;color:#4D6459;">
    Un score mayor indica mayor riesgo estimado en relación con otros tramos de la Red Vial Nacional. La predicción de afectación es una señal para priorizar la revisión operativa.
    </div>
    </div>
    """)

    pasos = [
        ("01", "Fuentes", "MTC · OSITRAN · IDEP", False),
        ("02", "Cloud Storage", "Bronze", False),
        ("03", "Cloud Storage", "Silver", False),
        ("04", "Cloud Storage", "Gold", False),
        ("05", "Dataproc", "PySpark", False),
        ("06", "Machine Learning", "Random Forest", True),
        ("07", "Optimización", "Dijkstra", False),
        ("08", "BigQuery", "Consulta analítica", False),
        ("09", "Sistema web", "Apoyo a decisiones", False),
    ]
    cajas_pasos = []
    for num, tit, sub, activo in pasos:
        bg = "#E7F3EC" if activo else "#F8FAF9"
        borde = "#B6D8C6" if activo else "#E5EBE8"
        col_t = "#145A3E" if activo else "#13251E"
        cajas_pasos.append(f"""
        <div style="background:{bg};border:1px solid {borde};border-radius:10px;padding:12px 10px;flex:1;min-width:105px;">
        <div style="font-size:0.68rem;font-weight:600;color:#7A8C83;margin-bottom:6px;">{num}</div>
        <div style="font-size:0.80rem;font-weight:700;color:{col_t};margin-bottom:3px;">{tit}</div>
        <div style="font-size:0.72rem;color:#677970;">{sub}</div>
        </div>
        """)

    render_html(f"""
    <div class="ransa-card" style="margin-bottom:16px;">
    <div style="display:flex;justify-content:space-between;align-items:center;margin-bottom:14px;">
    <div>
    <div style="font-size:1.05rem;font-weight:700;color:#13251E;">Del dato público a la decisión logística</div>
    <div style="font-size:0.78rem;color:#6E8077;">Arquitectura de procesamiento y consumo analítico</div>
    </div>
    <span class="ransa-pill-green">GOOGLE CLOUD</span>
    </div>
    <div style="display:flex;flex-wrap:wrap;gap:8px;margin-bottom:14px;">
    {"".join(cajas_pasos)}
    </div>
    <div style="display:flex;justify-content:space-between;align-items:center;font-size:0.76rem;color:#6E8077;border-top:1px solid #ECF0EE;padding-top:10px;">
    <span>Grafo vial: {GRAFO_NODOS:,} nodos · {GRAFO_ARISTAS:,} aristas</span>
    <span style="font-weight:600;color:#1A5E43;">Criterios de ruta: SHORTEST · BALANCED · RISK PRIORITY</span>
    </div>
    </div>
    """)

    b_izq, b_der = st.columns(2, gap="medium")
    with b_izq:
        render_html("""
        <div class="ransa-card" style="height:100%;">
        <div style="font-size:1.05rem;font-weight:700;color:#13251E;margin-bottom:6px;">Fuentes e información integrada</div>
        <div style="font-size:0.76rem;font-weight:700;color:#1B6E4E;margin-bottom:14px;">MTC · OSITRAN · IDEP</div>
        <div style="display:grid;grid-template-columns:1fr 1fr;gap:8px 18px;font-size:0.84rem;color:#41544B;margin-bottom:16px;">
        <div>• Red Vial Nacional</div>
        <div>• Flujo vehicular en peajes</div>
        <div>• Emergencias e interrupciones</div>
        <div>• Transporte terrestre de carga</div>
        <div>• Accidentes de tránsito</div>
        <div>• Información geoespacial</div>
        </div>
        <div style="font-size:0.75rem;color:#788980;border-top:1px solid #ECF0EE;padding-top:10px;">
        Cobertura del análisis: 7,058 tramos viales del Perú
        </div>
        </div>
        """)

    with b_der:
        render_html("""
        <div class="ransa-card" style="height:100%;">
        <div style="font-size:1.05rem;font-weight:700;color:#13251E;margin-bottom:14px;">Alcance y uso responsable</div>
        <div style="display:flex;gap:12px;margin-bottom:10px;font-size:0.84rem;color:#364940;">
        <span style="font-weight:700;color:#1B6E4E;">01</span>
        <span>Herramienta analítica basada en información histórica oficial.</span>
        </div>
        <div style="display:flex;gap:12px;margin-bottom:10px;font-size:0.84rem;color:#364940;">
        <span style="font-weight:700;color:#1B6E4E;">02</span>
        <span>No es un GPS ni un servicio de alertas viales en tiempo real.</span>
        </div>
        <div style="display:flex;gap:12px;margin-bottom:16px;font-size:0.84rem;color:#364940;">
        <span style="font-weight:700;color:#1B6E4E;">03</span>
        <span>Complementa el criterio especializado del equipo de transporte y seguridad vial.</span>
        </div>
        <div style="font-size:0.75rem;color:#788980;border-top:1px solid #ECF0EE;padding-top:10px;">
        Proyecto académico · Ingeniería de Sistemas y Big Data
        </div>
        </div>
        """)

    renderizar_pie_pagina(
        "Ransa Comercial S.A. / Inteligencia de riesgo vial",
        "Transparencia del modelo y trazabilidad analítica",
    )
