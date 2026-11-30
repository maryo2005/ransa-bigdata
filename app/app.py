"""app.py

Punto de entrada de la interfaz analítica de apoyo a decisiones logísticas
para Ransa Comercial S.A. (Streamlit + BigQuery + Plotly).
"""

from pathlib import Path
import sys
from typing import Any

import pandas as pd
import plotly.express as px
import streamlit as st


APP_DIR = Path(__file__).resolve().parent
if str(APP_DIR) not in sys.path:
    sys.path.insert(0, str(APP_DIR))

from services.bigquery_service import BigQueryService, BigQueryServiceError  # noqa: E402
from services.route_service import ponderar_alternativas  # noqa: E402


@st.cache_data(ttl=300, show_spinner=False)
def obtener_rutas_bigquery(limite: int = 50) -> list[dict[str, Any]]:
    servicio = BigQueryService()
    return servicio.listar_comparacion_rutas(limite=limite)


def _fmt_num(valor: Any, decimales: int = 2, sufijo: str = "") -> str:
    if valor is None:
        return "N/D"
    try:
        return f"{float(valor):,.{decimales}f}{sufijo}"
    except (TypeError, ValueError):
        return str(valor)


def renderizar_kpis(mejor_ruta: dict[str, Any]) -> None:
    col1, col2, col3, col4 = st.columns(4)

    escenario = str(mejor_ruta.get("SCENARIO") or "N/D")
    distancia = mejor_ruta.get("TOTAL_DISTANCE_KM")
    inc_dist = mejor_ruta.get("DISTANCE_INCREASE_PCT")
    riesgo = mejor_ruta.get("WEIGHTED_RISK_SCORE")
    red_exp = mejor_ruta.get("EXPOSURE_REDUCTION_PCT")
    segmentos = mejor_ruta.get("N_SEGMENTS")
    costo_din = mejor_ruta.get("COSTO_DINAMICO")

    col1.metric(
        label="Escenario Recomendado (Dinámico)",
        value=escenario,
        delta=f"{int(segmentos)} tramos" if segmentos is not None else None,
        delta_color="off",
    )
    col2.metric(
        label="Distancia Total",
        value=_fmt_num(distancia, 2, " km"),
        delta=(
            f"{float(inc_dist):+.2f}% vs. ruta más corta"
            if inc_dist is not None
            else None
        ),
        delta_color="inverse",
    )
    col3.metric(
        label="Weighted Risk Score",
        value=_fmt_num(riesgo, 4),
        delta=(
            f"{float(red_exp):+.2f}% reducción exposición"
            if red_exp is not None
            else None
        ),
        delta_color="normal",
    )
    col4.metric(
        label="Costo Multiobjetivo (α·D + β·R)",
        value=_fmt_num(costo_din, 4),
    )


def renderizar_graficos(df_rutas: pd.DataFrame) -> None:
    col_izq, col_der = st.columns(2)

    with col_izq:
        fig_bar = px.bar(
            df_rutas,
            x="SCENARIO",
            y="COSTO_DINAMICO",
            color="RECOMENDADA",
            text_auto=".4f",
            title="Costo Compuesto Dinámico por Escenario",
            labels={
                "SCENARIO": "Escenario de Ruta",
                "COSTO_DINAMICO": "Costo Dinámico (menor es mejor)",
                "RECOMENDADA": "Óptima actual",
            },
            color_discrete_map={True: "#1b9e77", False: "#64748b"},
        )
        fig_bar.update_layout(xaxis_title="Escenario", yaxis_title="Costo Dinámico")
        st.plotly_chart(fig_bar, use_container_width=True)

    with col_der:
        fig_scatter = px.scatter(
            df_rutas,
            x="TOTAL_DISTANCE_KM",
            y="TOTAL_RISK_EXPOSURE",
            size="N_SEGMENTS" if "N_SEGMENTS" in df_rutas.columns else None,
            color="SCENARIO",
            symbol="RECOMENDADA",
            hover_data=[
                c for c in (
                    "WEIGHTED_RISK_SCORE",
                    "DISTANCE_INCREASE_PCT",
                    "EXPOSURE_REDUCTION_PCT",
                    "COSTO_DINAMICO",
                )
                if c in df_rutas.columns
            ],
            title="Compromiso Distancia vs. Exposición Acumulada al Riesgo",
            labels={
                "TOTAL_DISTANCE_KM": "Distancia Total (km)",
                "TOTAL_RISK_EXPOSURE": "Exposición Total al Riesgo",
                "SCENARIO": "Escenario",
            },
        )
        st.plotly_chart(fig_scatter, use_container_width=True)


def main():
    st.set_page_config(
        page_title="Ransa — Optimización de Rutas por Riesgo Vial",
        layout="wide",
    )
    st.title("Optimización Analítica de Rutas Logísticas — Ransa Comercial S.A.")
    st.caption(
        "Evaluación combinada de distancia e índice de riesgo estimado sobre la Red Vial Nacional "
        "(`ransa-big-data-2026.ransa_gold_analytics`, región `southamerica-west1`)"
    )

    st.sidebar.header("Parámetros de Priorización")
    alpha = st.sidebar.slider(
        "Peso de la distancia (α)",
        min_value=0.0,
        max_value=1.0,
        value=0.45,
        step=0.05,
    )
    st.sidebar.metric("Peso del riesgo vial (β)", f"{1.0 - alpha:.2f}")

    if st.sidebar.button("Actualizar datos de BigQuery"):
        st.cache_data.clear()

    st.sidebar.markdown("---")
    st.sidebar.info(
        "💡 **Ransa Analytics (Figma)**: Para ejecutar la aplicación ejecutiva completa con 6 módulos, "
        "mapas interactivos y diseño Figma, ejecute:\n\n"
        "`streamlit run src/interface/app.py`"
    )

    try:
        with st.spinner("Consultando escenarios en BigQuery (southamerica-west1)..."):
            rutas_raw = obtener_rutas_bigquery(limite=50)
    except BigQueryServiceError as exc:
        st.error(
            "No se pudo conectar o consultar BigQuery. Verifique sus credenciales "
            "(`gcloud auth application-default login`), permisos IAM sobre el proyecto "
            "`ransa-big-data-2026` y que exista la vista `vw_comparacion_rutas` en `southamerica-west1`."
        )
        st.caption(f"Detalle técnico: {exc}")
        return
    except Exception as exc:
        st.error(f"Ocurrió un error inesperado al cargar datos desde BigQuery: {exc}")
        return

    if not rutas_raw:
        st.warning(
            "La conexión con BigQuery fue exitosa, pero la vista `vw_comparacion_rutas` "
            "no devolvió registros actualmente."
        )
        return

    rutas_ponderadas = ponderar_alternativas(rutas_raw, alpha_distancia=alpha)
    renderizar_kpis(rutas_ponderadas[0])

    st.subheader("Comparación de Escenarios Evaluados")
    df_comparacion = pd.DataFrame(rutas_ponderadas)
    columnas_orden = [
        c for c in (
            "RANKING_DINAMICO",
            "RECOMENDADA",
            "SCENARIO",
            "TOTAL_DISTANCE_KM",
            "TOTAL_RISK_EXPOSURE",
            "WEIGHTED_RISK_SCORE",
            "N_SEGMENTS",
            "DISTANCE_INCREASE_PCT",
            "EXPOSURE_REDUCTION_PCT",
            "IS_RECOMMENDED",
            "COSTO_DINAMICO",
        )
        if c in df_comparacion.columns
    ]
    st.dataframe(df_comparacion[columnas_orden], use_container_width=True, hide_index=True)

    st.subheader("Análisis Visual de Alternativas")
    renderizar_graficos(df_comparacion)


if __name__ == "__main__":
    main()
