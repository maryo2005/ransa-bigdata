# Comparación Final de Modelos Predictivos (`Spark MLlib`)

## 1. Diseño experimental común

Los cuatro modelos candidatos fueron entrenados y evaluados bajo exactamente las mismas condiciones experimentales para garantizar una comparación justa y libre de fuga de datos:

- **Unidad de análisis:** `7,058` tramos de la Red Vial Nacional (`160` rutas en total).
- **Variable objetivo:** `AFECTACION_TRAMO` (`label ∈ {0, 1}`), construida con emergencias viales 2026 (tasa base positiva en `TEST`: `10.13%`, es decir, `145` tramos afectados de `1,431`).
- **Particionamiento agrupado por `RUTA_JOIN`:**
  - `FIT`: `4,501` tramos (`102` rutas) — ajuste durante búsqueda de hiperparámetros.
  - `VALIDATION`: `1,126` tramos (`26` rutas) — selección de hiperparámetros y umbral.
  - `TRAIN` (`FIT ∪ VALIDATION`): `5,627` tramos (`128` rutas) — reentrenamiento del modelo final congelado.
  - `TEST`: `1,431` tramos (`32` rutas independientes) — evaluación final única.
- **Vector de entrada:** `38` predictores de infraestructura vial, geometría, siniestralidad histórica 2025, flujo en peajes 2025 y parque de carga departamental 2025.
- **Criterio rector de selección:** **PR-AUC (`areaUnderPR`)** en `TEST`, complementado por `ROC-AUC`, `F1-Score`, `Recall`, `Precision` y matriz de confusión.

---

## 2. Tabla comparativa en `VALIDATION` y `TEST`

| Modelo | Responsable | PR-AUC (`VAL`) | **PR-AUC (`TEST`)** | ROC-AUC (`TEST`) | Precision (`TEST`) | Recall (`TEST`) | F1-Score (`TEST`) | Accuracy (`TEST`) | Matriz `TEST` (`TP/FP/FN/TN`) |
| :--- | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| **Random Forest** (`numTrees=100, depth=8`) | Lorena | 0.2188 | **0.2221** | **0.7073** | **0.2259** | 0.3724 | **0.2813** | **0.8071** | `54 / 185 / 91 / 1101` |
| **Decision Tree** (`depth=5, thr=0.60`) | Álvaro | 0.2446 | **0.1911** | 0.6318 | 0.1760 | **0.4552** | 0.2538 | 0.7289 | `66 / 309 / 79 / 977` |
| **GBTClassifier** (`iter=50, depth=6, lr=0.05`) | Kiara | 0.2050 | **0.1730** | 0.6342 | 0.1853 | 0.3310 | 0.2376 | 0.7848 | `48 / 211 / 97 / 1075` |
| **Logistic Regression** (`reg=0.01, L2, thr=0.65`) | Maryory | — | *En GCS*\* | *En GCS*\* | *En GCS*\* | *En GCS*\* | *En GCS*\* | *En GCS*\* | *Ver nota*\* |
| *Baseline mayoritario (siempre 0)* | Referencia | N/A | N/A | N/A | 0.0000 | 0.0000 | 0.0000 | 0.8987 | `0 / 0 / 145 / 1286` |

> \* **Nota de trazabilidad:** las métricas en `TEST` de `LogisticRegression` ya fueron generadas y almacenadas en `gs://ransa-big-data-2026-lake/gold/model_metrics/logistic_regression_test_2026/` por `33_fit_final_logistic_and_test.py`. Al ejecutar `spark-submit src/modeling/40_compare_models.py` en Dataproc se vuelcan automáticamente a `evidence/modeling/logistic_regression/metrics.json` y `evidence/modeling/model_comparison.csv`.

---

## 3. Análisis comparativo y justificación técnica

1. **Superación efectiva del baseline mayoritario:** aunque predecir siempre `0` arroja una `Accuracy` engañosa de `89.87%`, deja **100% desprotegida** la operación logística (`TP = 0`, `Recall = 0`). Todos los modelos entrenados logran capturar entre el `33%` y el `45.5%` de los tramos afectados en rutas completamente nuevas (`TEST`).
2. **Comparación entre algoritmos de árboles (DT vs. GBT vs. RF):**
   - **Decision Tree (`PR-AUC = 0.1911`)** alcanza el mayor **Recall (`45.52%`, `66` tramos críticos detectados)** y ofrece máxima interpretabilidad, pero a costa de un mayor volumen de falsas alarmas (`FP = 309`).
   - **GBT (`PR-AUC = 0.1730`)** sufre mayor caída entre `VALIDATION` y `TEST` debido a la sensibilidad del boosting secuencial frente al cambio de distribución espacial entre rutas (`RUTA_JOIN`).
   - **Random Forest (`PR-AUC = 0.2221`)** lidera en las cuatro métricas clave de discriminación y equilibrio (**PR-AUC = `0.2221`**, **ROC-AUC = `0.7073`**, **Precision = `0.2259`**, **F1-Score = `0.2813`**), manteniendo estabilidad plena entre `VALIDATION` (`0.2188`) y `TEST` (`0.2221`). El promediado de `100` árboles descorrelacionados amortigua el ruido entre corredores viales distintos.
3. **Selección del modelo ganador para el optimizador de rutas:**
   - Entre los modelos con métricas consolidadas en el repositorio, **Random Forest (`RandomForestClassifier`)** es el **modelo ganador** bajo el criterio principal **PR-AUC (`0.2221` > `0.1911` > `0.1730`, más de `2.19x` sobre la tasa base aleatoria de `0.1013`)**.
   - Una vez ejecutado `40_compare_models.py` contra el Parquet en GCS de `LogisticRegression`, se ratificará automáticamente en `evidence/modeling/model_comparison.csv` si `RandomForest` mantiene el primer lugar definitivo para alimentar `src/optimization/41_score_all_segments.py`.
