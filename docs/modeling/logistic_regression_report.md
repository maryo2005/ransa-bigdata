# Modelado predictivo con Regresión Logística Regularizada (`LogisticRegression`) — Maryory

## 1. Metodología, particiones y reglas de control

- **Preprocesamiento lineal sin fuga de información:** dado que la Regresión Logística con penalización L1/L2 es sensible a la escala de las variables numéricas, el escalado (`StandardScaler`) y codificación se ajustaron exclusivamente sobre los subconjuntos de entrenamiento (`FIT` para tuning en `31_build_tuning_features_fit_only.py` y `TRAIN` para el modelo final en `29_build_common_ml_features.py`).
- **Selección de hiperparámetros y umbral:** búsqueda sobre combinaciones de `regParam` y `elasticNetParam` evaluadas en `VALIDATION` (`1,126` filas) mediante **PR-AUC** (`areaUnderPR`), junto con calibración del umbral de clasificación sobre `VALIDATION`.
- **Entrenamiento final y evaluación en `TEST`:** con los hiperparámetros congelados, el modelo final se ajustó sobre `TRAIN` (`5,627` filas, con ponderación por desbalance `CLASS_WEIGHT`) y se evaluó por única vez sobre `TEST` (`1,431` filas: `145` positivos reales y `1,286` negativos reales).
- **Scripts asociados:**
  - Tuning: `src/modeling/logistic_regression/32_tune_logistic_regression.py`
  - Entrenamiento final y evaluación: `src/modeling/logistic_regression/33_fit_final_logistic_and_test.py`

---

## 2. Configuración congelada desde `VALIDATION`

| Parámetro | Valor congelado | Significado técnico |
| :--- | :---: | :--- |
| `regParam` | `0.01` | Intensidad de regularización moderada para evitar sobreajuste |
| `elasticNetParam` | `0.0` | Penalización **Ridge (L2 pura)**, conservando contribución suave de las 38 features |
| `threshold` | `0.65` | Corte sobre probabilidad ponderada para equilibrar Precision y Recall |

---

## 3. Artefactos en GCS y sincronización de métricas

El script `33_fit_final_logistic_and_test.py` persiste sus salidas finales en Google Cloud Storage:

- **Modelo entrenado:** `gs://ransa-big-data-2026-lake/models/final/logistic_regression_2026/`
- **Métricas en `TEST` (Parquet):** `gs://ransa-big-data-2026-lake/gold/model_metrics/logistic_regression_test_2026/`
- **Predicciones en `TEST` (Parquet):** `gs://ransa-big-data-2026-lake/gold/predictions/logistic_regression_test_2026/`

### Sincronización hacia el repositorio
Para poblar automáticamente `evidence/modeling/logistic_regression/metrics.json` y actualizar la fila correspondiente en `evidence/modeling/model_comparison.csv` sin transcripción manual, ejecutar en Dataproc / entorno con acceso al bucket:

```bash
spark-submit src/modeling/40_compare_models.py
```
