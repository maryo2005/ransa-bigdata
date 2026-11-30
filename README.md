# Big Data y Analítica para la Optimización de Rutas Logísticas

## Empresa de aplicación
**Ransa Comercial S.A.**

## Integrantes
- Kiara Aguilar Chacón
- Álvaro Arroyo Terán
- Maryory Valencia Galarreta
- Lorena Vásquez Carrillo

---

## 1. Objetivo del Proyecto
Integrar y analizar seis fuentes oficiales del sector transporte en el Perú (infraestructura vial, geometrías espaciales, emergencias viales, siniestralidad en carreteras, flujo en peajes y parque de transporte de carga) mediante una plataforma distribuida **Big Data Medallion (Bronze → Silver → Gold)** en **Google Cloud Platform**, con el fin de estimar el riesgo de afectación por tramo de la Red Vial Nacional y recomendar rutas logísticas óptimas equilibrando distancia y exposición al riesgo.

---

## 2. Arquitectura de la Solución

### Evolución de infraestructura
1. **Fase base On-Premise (laboratorio distribuido inicial):** clúster de dos nodos Debian 12 (`ransa-master` y `ransa-worker1`) interconectados por Tailscale con Hadoop 3.3.6 (HDFS + YARN), OpenJDK 17 y Apache Spark.
2. **Arquitectura Cloud escalable (Google Cloud Platform):**
   - **Proyecto GCP:** `ransa-big-data-2026` (`southamerica-west1`)
   - **Data Lake Medallion:** Google Cloud Storage (`gs://ransa-big-data-2026-lake/`) en formato columnar **Apache Parquet + compresión Snappy**
   - **Procesamiento distribuido y ML:** Google Cloud Dataproc + **PySpark / Spark MLlib**
   - **Capa analítica serverless:** **Google BigQuery** (`ransa_gold_analytics`)
   - **Consumo y visualización:** Looker Studio e interfaz interactiva en **Streamlit** (`app/`)

Documentación detallada en [`docs/architecture/pipeline.md`](docs/architecture/pipeline.md) y controles IAM en [`docs/security/access_control.md`](docs/security/access_control.md).

---

## 3. Fuentes Oficiales Integradas (6 Datasets)

| # | Fuente | Organismo | Rol en el Pipeline | Script Silver |
| :-: | :--- | :--- | :--- | :--- |
| 1 | Emergencias viales (2026) | MTC | Construcción de la variable objetivo `AFECTACION_TRAMO` | `src/silver/01_emergencias_bronze_to_silver.py` |
| 2 | Red Vial Nacional | MTC | Maestro estructural de `7,058` tramos y `160` rutas | `src/silver/02_red_vial_bronze_to_silver.py` |
| 3 | Accidentes en carreteras | OSITRAN | Siniestralidad histórica por corredor vial | `src/silver/03_accidentes_bronze_to_silver.py` |
| 4 | Flujo vehicular en peajes | MTC | Intensidad de tránsito ligero/pesado | `src/silver/04_flujo_peajes_bronze_to_silver.py` |
| 5 | Red Vial Geoespacial | MTC / IDEP | Atributos espaciales y longitud por tramo | `src/silver/05_red_vial_geo_bronze_to_silver.py` |
| 6 | Transporte de carga | MTC | Flota habilitada pseudonimizada con SHA-256 (`1.39M` filas) | `src/silver/06_transporte_carga_bronze_to_silver.py` |

El inventario maestro se encuentra en [`data/manifest/manifest.csv`](data/manifest/manifest.csv), muestras reproducibles en `data/sample/` y el consolidado de calidad en [`evidence/quality/quality_summary.csv`](evidence/quality/quality_summary.csv).

---

## 4. Estructura del Repositorio

```text
ransa-bigdata/
├── config/project_config.yaml      # Parámetros centralizados GCP, GCS, ML y BigQuery
├── data/
│   ├── manifest/manifest.csv       # Inventario de datasets oficiales
│   └── sample/                     # Muestras ligeras CSV reproducibles
├── docs/
│   ├── architecture/pipeline.md    # Arquitectura extremo a extremo
│   ├── cloud/dataproc_smoke_test.md
│   ├── modeling/                   # Reportes individuales y model_comparison.md
│   ├── bigquery/bigquery_design.md
│   ├── security/access_control.md  # Gobierno IAM, UBLA y pseudonimización
│   └── interface/system_design.md
├── evidence/
│   ├── quality/                    # Resumen consolidado de las 6 fuentes Silver
│   ├── performance/                # Benchmark CSV vs. Parquet+Snappy (~3.14x mejora)
│   ├── scalability/                # Pruebas 1x / 10x / 100x en Dataproc
│   ├── modeling/                   # Métricas JSON/CSV, capturas y model_comparison.csv
│   └── security/                   # Evidencias auditables de permisos IAM y buckets
├── src/
│   ├── smoke_test/                 # Verificación inicial de Dataproc + GCS
│   ├── silver/                     # Limpieza, tipado y pseudonimización (01–06)
│   ├── quality/                    # Perfilado individual y consolidado (01–07)
│   ├── gold/                       # Integración de 7,058 tramos / 88 columnas (06–25)
│   ├── modeling/                   # Preparación común (26–31), 4 modelos (32–39) y comparación (40)
│   ├── performance/                # Benchmark formato CSV vs. Parquet
│   ├── scalability/                # Generador sintético y benchmark 1x/10x/100x
│   ├── optimization/               # Scoring global y optimizador multiobjetivo (41–44)
│   └── bigquery/                   # Publicación y validación post-carga (45–46)
├── sql/bigquery/                   # Vistas analíticas y consultas de dashboard (01–03)
├── app/                            # Interfaz interactiva de apoyo logístico
└── tests/                          # Suite de pruebas automatizadas con pytest
```

---

## 5. Modelado Predictivo (`Spark MLlib`) y Resultados

- **Dataset integrado Gold:** `7,058` tramos únicos (`160` rutas) y `38` features predictoras.
- **Partición agrupada por `RUTA_JOIN` (cero fuga espacial):** `FIT = 4,501` | `VALIDATION = 1,126` | `TRAIN = 5,627` | `TEST = 1,431` (`145` positivos reales).
- **Métrica principal de selección:** **PR-AUC** debido al desbalance de clases (`~10.1%` positivos).

| Modelo | Scripts (`src/modeling/`) | PR-AUC (`TEST`) | ROC-AUC (`TEST`) | F1 (`TEST`) | Recall (`TEST`) |
| :--- | :--- | :---: | :---: | :---: | :---: |
| **Random Forest** *(Líder actual)* | `random_forest/34_...`, `35_...` | **0.2221** | **0.7073** | **0.2813** | 0.3724 |
| **Decision Tree** | `decision_tree/38_...`, `39_...` | 0.1911 | 0.6318 | 0.2538 | **0.4552** |
| **Gradient-Boosted Trees (GBT)** | `gbt/36_...`, `37_...` | 0.1730 | 0.6342 | 0.2376 | 0.3310 |
| **Logistic Regression** | `logistic_regression/32_...`, `33_...` | *En GCS (`40_compare_models.py`)* | — | — | — |

Detalle completo en [`docs/modeling/model_comparison.md`](docs/modeling/model_comparison.md) y [`evidence/modeling/model_comparison.csv`](evidence/modeling/model_comparison.csv).

---

## 6. Rendimiento, Escalabilidad, BigQuery e Interfaz

- **Rendimiento (`src/performance/`):** sobre `1,394,094` registros de `transporte_carga`, **Parquet + Snappy** redujo la mediana de ejecución de `9.1150 s` a `2.9045 s` (**`~3.14x` más rápido** que CSV). Ver [`evidence/performance/benchmark_csv_vs_parquet_report.md`](evidence/performance/benchmark_csv_vs_parquet_report.md).
- **Escalabilidad (`src/scalability/`):** validación controlada de volúmenes `1x`, `10x` y `100x` en Dataproc aislada bajo `gs://ransa-big-data-2026-lake/test/scalability/`. Ver [`evidence/scalability/scalability_report.md`](evidence/scalability/scalability_report.md).
- **Optimización y Capa Analítica (`src/optimization/`, `src/bigquery/`, `app/`):** puntuación global de tramos (`SCORE_RIESGO`), función de costo compuesto $\text{Costo} = \alpha \cdot \text{Distancia}_{\text{norm}} + \beta \cdot \text{Riesgo}_{\text{norm}}$, publicación en `ransa_gold_analytics` (BigQuery) y consulta interactiva en `app/app.py`.

---

## 7. Instalación y Ejecución

```bash
# 1. Instalar dependencias locales
pip install -r requirements.txt

# 2. Ejecutar suite de validaciones locales
pytest -q

# 3. Consolidar comparación de modelos (Dataproc o modo local)
spark-submit src/modeling/40_compare_models.py
python src/modeling/40_compare_models.py --local-only

# 4. Autenticación con Google Cloud (lectura de BigQuery)
gcloud auth application-default login
gcloud config set project ransa-big-data-2026

# 5. Ejecutar interfaz interactiva (Ransa Analytics)
streamlit run src/interface/app.py
```

### Estructura de la aplicación web (`src/interface/`):
- `app.py`: Punto de entrada de Streamlit y router de navegación corporativa.
- `services/bigquery_service.py`: Servicio centralizado de consultas a BigQuery (`ransa_gold_analytics`) con caching `@st.cache_data`.
- `components/components.py`: Componentes visuales reutilizables (sidebar oscuro, banner superior, tarjetas métricas y avisos metodológicos).
- `styles/theme.css`: Hoja de estilos con la paleta e identidad visual de Ransa.
- `pages/`: Módulos de las 6 vistas funcionales (`_01_inicio`, `_02_planificar_ruta`, `_03_mapa_riesgo`, `_04_analisis_corredor`, `_05_detalle_tramos`, `_06_informacion_modelo`).
