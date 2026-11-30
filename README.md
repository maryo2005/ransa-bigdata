# Optimización de Rutas Logísticas con Big Data y Analítica de Datos — Ransa Comercial S.A.

Proyecto académico de la asignatura **Big Data y Analítica de Datos** (Universidad Privada Antenor Orrego - UPAO, periodo **2026-20**, Ciclo VIII). Integra seis fuentes públicas oficiales sobre infraestructura vial, emergencias, accidentes, flujo vehicular y transporte de carga para evaluar el riesgo por tramo de la Red Vial Nacional y apoyar la comparación de rutas logísticas para **Ransa Comercial S.A.**.

## Integrantes y roles

| Integrante | 1.ª mitad del semestre | 2.ª mitad del semestre |
| :--- | :--- | :--- |
| **Aguilar Chacón, Kiara** | Calidad y documentación | Análisis y modelado |
| **Arroyo Terán, Álvaro** | Coordinación | Ingeniería de datos |
| **Valencia Galarreta, Maryory** | Análisis y modelado | Calidad y documentación |
| **Vásquez Carrillo, Lorena** | Ingeniería de datos | Coordinación |

---

## Arquitectura de la solución

Tras evaluar el entorno local (*On-Premise* con Hadoop/YARN/Spark y pruebas de memoria/CPU), la solución se desplegó en **Google Cloud Platform (GCP)** (`southamerica-west1`) desacoplando almacenamiento, cómputo y consumo analítico:

- **Almacenamiento (Data Lake Medallion en GCS):** bucket `gs://ransa-big-data-2026-lake/` organizado en capas **Bronze** (inmutable, ~330.06 MiB / 15 objetos), **Silver** (limpieza, estandarización y banderas de calidad en **Parquet + Snappy**) y **Gold** (tablas integradas, variables agregadas y conjuntos de modelado en **Parquet + Snappy**, incluyendo `dataset_integrado_tramos_2026/` con 7,058 tramos únicos y 88 columnas).
- **Procesamiento distribuido:** clúster efímero **Cloud Dataproc** (`ransa-spark`, región `southamerica-west1`, 1 nodo master `e2-standard-2` y 2 nodos worker `e2-standard-2`, con `--delete-max-idle=60m`) ejecutando trabajos **Apache Spark / PySpark** y **Spark MLlib**.
- **Optimización y grafos:** cálculo de `RISK_SCORE` con el modelo ganador (**Random Forest**), construcción del grafo vial (5,637 nodos y 5,666 aristas en la componente principal; 80.36% de cobertura de segmentos válidos) y optimización mediante **Dijkstra** bajo los criterios `SHORTEST`, `BALANCED` y `RISK_PRIORITY`.
- **Capa analítica y consumo:** dataset `ransa-big-data-2026.ransa_gold_analytics` en **Google BigQuery** (tablas dimensionales/hechos y vistas como `vw_tramos_riesgo`, `vw_comparacion_rutas`, `vw_ruta_recomendada_detalle` y `vw_resumen_corredores`) y tablero en **Looker Studio**.

```text
Fuentes oficiales (MTC / OSITRAN / IDEP)
  └─► Bronze (GCS: gs://ransa-big-data-2026-lake/bronze/)
        └─► Silver (Dataproc + PySpark, Parquet + Snappy, flags DQ y SHA-256)
              └─► Gold (dataset_integrado_tramos_2026/ y datasets ML)
                    └─► Random Forest (Spark MLlib) ─► RISK_SCORE
                          └─► Grafo vial + Dijkstra (SHORTEST / BALANCED / RISK_PRIORITY)
                                └─► BigQuery (ransa_gold_analytics) ─► Looker Studio / Ransa Analytics
```

---

## Fuentes de datos

El proyecto utiliza exclusivamente fuentes públicas abiertas (sin datos internos privados de Ransa ni identificadores personales en texto plano en capas analíticas):

1. **Emergencias en la Red Vial Nacional** — MTC (1,362 registros; 01/01/2026 – 20/08/2026).
2. **Red Vial Nacional del Sistema Nacional de Carreteras (2022–2025)** — MTC (34,761 registros).
3. **Red Vial Nacional Geoespacial (2024)** — MTC / IDEP (7,058 segmentos viales; shapefile/ZIP).
4. **Transporte Terrestre de Carga Nacional (2022–2024 y 2025)** — MTC (1,394,094 registros en total en Silver; identificadores sensibles tratados con SHA-256 y campos innecesarios eliminados).
5. **Accidentes de Tránsito - Carreteras (2019 – marzo 2026)** — OSITRAN (41,833 registros iniciales; trazabilidad con `FILA_HASH`).
6. **Flujo vehicular registrado en las Unidades de Peaje de la Red Vial Nacional (2014–2026 I Trimestre)** — MTC (11,532 registros).

---

## Estructura del repositorio

```text
ransa-bigdata/
├── app/                  # Interfaz ligera y servicios BigQuery / ponderación
├── config/               # Configuración centralizada (project_config.yaml)
├── data/                 # manifest/ y sample/ (muestras/metadatos ligeros; sin datasets pesados)
├── evidence/             # Evidencias de calidad, modelos, rendimiento, escalabilidad y seguridad
├── notebooks/            # Notebooks exploratorios y de apoyo
├── scripts/              # Scripts auxiliares
├── src/
│   ├── ingestion/        # Ingesta y carga a Bronze
│   ├── transformation/   # Transformaciones hacia Silver / Gold
│   ├── quality/          # Validaciones y consolidación de calidad (ej. 07_quality_summary.py)
│   ├── integration/      # Integración por tramo, grafo vial y optimización de rutas
│   ├── modeling/         # Tuning, entrenamiento y evaluación de modelos (RF, DT, LR, GBT)
│   └── interface/        # Aplicación web ejecutiva Ransa Analytics (Streamlit + Figma)
│       ├── app.py        # Punto de entrada y navegación (6 módulos)
│       ├── components/   # Componentes visuales y tarjetas KPI
│       ├── pages/        # Vistas funcionales (Inicio, Planificar, Mapa, Corredor, Detalle, Modelo)
│       ├── services/     # Clientes BigQuery y parser de geometrías GeoJSON
│       └── styles/       # Hoja de estilos corporativa (theme.css)
├── tests/                # Pruebas automatizadas (pytest)
├── .gitignore            # Exclusión de credenciales, .env y archivos pesados
└── README.md
```

---

## Requisitos del entorno y configuración en GCP

### Requisitos
- Cuenta y proyecto en **Google Cloud Platform** con facturación/créditos activos (ej. `ransa-big-data-2026`) y región `southamerica-west1`.
- **Google Cloud CLI (`gcloud`)** configurado y APIs habilitadas: `dataproc.googleapis.com`, `bigquery.googleapis.com`, `storage.googleapis.com` y `iam.googleapis.com`.
- **Python 3.x** y **Apache Spark / PySpark** (en el entorno local o en Cloud Dataproc).
- Cuenta de servicio dedicada para Dataproc con permisos acotados al bucket del proyecto, evitando credenciales personales en código.

### Variables y creación del bucket / clúster efímero
```bash
export PROJECT_ID="ransa-big-data-2026"
export REGION="southamerica-west1"
export BUCKET="${PROJECT_ID}-lake"
export SA_NAME="ransa-dataproc"

gcloud config set project "${PROJECT_ID}"
gcloud config set compute/region "${REGION}"

gcloud storage buckets create "gs://${BUCKET}" \
  --location="${REGION}" \
  --uniform-bucket-level-access

gcloud dataproc clusters create ransa-spark \
  --region="${REGION}" \
  --service-account="${SA_NAME}@${PROJECT_ID}.iam.gserviceaccount.com" \
  --master-machine-type=e2-standard-2 \
  --worker-machine-type=e2-standard-2 \
  --num-workers=2 \
  --master-boot-disk-size=50GB \
  --worker-boot-disk-size=50GB \
  --enable-component-gateway \
  --delete-max-idle=60m \
  --bucket="${BUCKET}"
```

### Ejecución de la aplicación web ejecutiva (Ransa Analytics)

1. **Autenticación con Google Cloud (lectura de BigQuery):**
```bash
gcloud auth application-default login
gcloud config set project ransa-big-data-2026
```

2. **Ejecutar la interfaz interactiva:**
```bash
streamlit run src/interface/app.py
```

---

## Orden de ejecución del pipeline

1. **Ingesta a Bronze (`src/ingestion/`):** descargar/validar las fuentes oficiales y cargar los archivos originales sin alterar a `gs://ransa-big-data-2026-lake/bronze/<fuente>/`.
2. **Procesamiento Bronze → Silver (`src/transformation/`):** convertir codificaciones a UTF-8, normalizar geometrías y códigos de ruta (`RUTA_NORMALIZADA`), aplicar reglas de limpieza sin imputación artificial ni eliminación ciega de registros dudosos, seudonimizar identificadores sensibles con SHA-256 en transporte de carga y guardar en **Parquet + Snappy** bajo `gs://ransa-big-data-2026-lake/silver/`.
3. **Control de calidad (`src/quality/`):** ejecutar `src/quality/07_quality_summary.py` para consolidar métricas, nulos y banderas `FLAG_*` (`evidence/quality/quality_summary.csv` y salidas en `gs://ransa-big-data-2026-lake/quality/`).
4. **Integración a Gold y splits de modelado (`src/integration/` y `src/transformation/`):** generar el dataset integrado por tramo (`dataset_integrado_tramos_2026/`, 7,058 tramos únicos, `repartition(2)`), definir `AFECTACION_TRAMO` y preparar las particiones `FIT` (4,501), `VALIDATION` (1,126) y `TEST` (1,431).
5. **Modelado y comparación (`src/modeling/`):** ajustar hiperparámetros en `FIT`/`VALIDATION` (sin tocar `TEST`), evaluar modelos en Spark MLlib (**Random Forest**, **Decision Tree**, **Logistic Regression** y **GBTClassifier**) y ejecutar la comparación final:
   ```bash
   python src/modeling/40_compare_models.py --local-only
   ```
6. **Scoring, grafo vial, optimización y BigQuery (`src/integration/`):** generar `RISK_SCORE` con **Random Forest** (`gs://ransa-big-data-2026-lake/gold/riesgo_tramos_random_forest_2026/`), construir el grafo vial, ejecutar **Dijkstra** (`SHORTEST`, `BALANCED`, `RISK_PRIORITY`) y cargar/validar tablas y vistas en `ransa-big-data-2026.ransa_gold_analytics` en BigQuery.
7. **Escalabilidad y evidencias (`evidence/`):** ejecutar el benchmark en escenarios `1X`, `10X` y `100X` y revisar los resultados guardados en `evidence/`.

---

## Resultados clave

- **Escalabilidad en Dataproc (benchmark):**
  - `1X` (1,394,094 filas): `19.1427 s` (2 particiones, 2 executors).
  - `10X` (13,940,940 filas): `9.3992 s` (3 particiones, 3 executors).
  - `100X` (139,409,400 filas): `31.1623 s` (8 particiones, 4 executors).
- **Selección de modelo en `TEST` (1,431 tramos; criterio principal `PR-AUC`):** **Random Forest** (`numTrees=100`, `maxDepth=8`, `minInstancesPerNode=1`) obtuvo `PR-AUC = 0.2221`, `ROC-AUC = 0.7073`, `F1 = 0.2813`, `Recall = 0.3724` y `Precision = 0.2259`, superando a Decision Tree (`0.1911`), Logistic Regression (`0.1904`) y GBTClassifier (`0.1730`).
- **Optimización de rutas (caso de demostración):** la alternativa `BALANCED` redujo la exposición acumulada estimada en **35.99%** (de `553.9279` a `354.5469`) con un incremento de distancia del **5.39%** (`886.85 km` vs. `841.53 km` en `SHORTEST`).

---

## Privacidad, gobierno y limitaciones

- **Marco normativo:** alineado con la **Ley N.° 29733** (Ley de Protección de Datos Personales) y su Reglamento (**D.S. N.° 016-2024-JUS**), además del **D.L. N.° 1412** y licencias abiertas de las fuentes estatales.
- **Limitaciones principales:** se trabaja con datos históricos/batch (sin tráfico ni emergencias en tiempo real), el `RISK_SCORE` es una medida relativa y no una probabilidad calibrada, el grafo cubre el `80.36%` de los segmentos válidos con tramos bidireccionales y no incorpora restricciones operativas internas de Ransa (pesos, peajes, combustible ni reglas de flota). No reemplaza un sistema GPS o TMS operativo.
