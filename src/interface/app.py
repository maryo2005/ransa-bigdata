"""app.py

Punto de entrada de Ransa Analytics — Inteligencia de riesgo vial.
Aplicación web en Streamlit para el apoyo a la toma de decisiones logísticas
y planificación de rutas seguras para Ransa Comercial S.A.

Ejecución local:
    streamlit run src/interface/app.py
"""

import sys
import os

# Asegurar que el directorio raíz del repositorio esté en el path de Python
_REPO_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
if _REPO_ROOT not in sys.path:
    sys.path.insert(0, _REPO_ROOT)

import streamlit as st

# 1. Configuración de Página (debe ser la primera llamada de Streamlit)
st.set_page_config(
    page_title="Ransa Analytics · Inteligencia de riesgo vial",
    page_icon="🛣️",
    layout="wide",
    initial_sidebar_state="expanded",
)

# 2. Inyección de estilos CSS corporativos
_CSS_PATH = os.path.join(os.path.dirname(__file__), "styles", "theme.css")
if os.path.exists(_CSS_PATH):
    with open(_CSS_PATH, "r", encoding="utf-8") as f:
        st.markdown(f"<style>{f.read()}</style>", unsafe_allow_html=True)

# 3. Importación de Componentes y Páginas
from src.interface.components.components import (
    render_sidebar,
    render_header,
)
from src.interface.services.geo_parser import parse_geojson_to_paths
from src.interface.pages import (
    _01_inicio as pg_inicio,
    _02_planificar_ruta as pg_planificar,
    _03_mapa_riesgo as pg_mapa,
    _04_analisis_corredor as pg_corredor,
    _05_detalle_tramos as pg_detalle,
    _06_informacion_modelo as pg_modelo,
)


def main():
    # Renderizar barra lateral con navegación corporativa
    pagina_activa = render_sidebar()

    # Renderizar encabezado superior
    render_header()

    # Router de navegación
    if pagina_activa == "Inicio / Resumen":
        pg_inicio.render()
    elif pagina_activa == "Planificar ruta":
        pg_planificar.render()
    elif pagina_activa == "Mapa de riesgo":
        pg_mapa.render()
    elif pagina_activa == "Análisis por corredor":
        pg_corredor.render()
    elif pagina_activa == "Detalle de tramos":
        pg_detalle.render()
    elif pagina_activa == "Información del modelo":
        pg_modelo.render()
    else:
        pg_inicio.render()


if __name__ == "__main__":
    main()
