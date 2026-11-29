"""app.py

Punto de entrada de la interfaz analítica de apoyo a decisiones logísticas
para Ransa Comercial S.A. (Streamlit).
"""

import streamlit as st
from services.route_service import ponderar_alternativas


def main():
    st.set_page_config(
        page_title="Ransa — Optimización de Rutas por Riesgo Vial",
        layout="wide",
    )
    st.title("Optimización Analítica de Rutas Logísticas — Ransa Comercial S.A.")
    st.caption(
        "Evaluación combinada de distancia e índice de riesgo estimado sobre la Red Vial Nacional"
    )

    alpha = st.sidebar.slider(
        "Peso de la distancia (α)",
        min_value=0.0,
        max_value=1.0,
        value=0.45,
        step=0.05,
    )
    st.sidebar.metric("Peso del riesgo vial (β)", f"{1.0 - alpha:.2f}")

    st.info(
        "Conecte las credenciales de lectura a BigQuery (`ransa_gold_analytics`) "
        "para explorar los corredores optimizados en tiempo real."
    )
    _ = ponderar_alternativas([], alpha_distancia=alpha)


if __name__ == "__main__":
    main()
