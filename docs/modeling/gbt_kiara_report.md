# Modelado predictivo con Gradient-Boosted Trees (`GBTClassifier`) — Kiara

## 1. Metodología, particiones y reglas de control

* **Selección de hiperparámetros:** entrenamiento sobre `FIT` (`4,501` filas) de `gs://ransa-big-data-2026-lake/gold/dataset_tuning_fit_validation_2026/`, utilizando `CLASS_WEIGHT_TUNING`. La selección de la configuración se realizó mediante **PR-AUC** (`areaUnderPR`) sobre `VALIDATION` (`1,126` filas), sin utilizar el conjunto `TEST`.

* **Entrenamiento final y evaluación:** una vez seleccionada la mejor configuración (`maxIter=50`, `maxDepth=6`, `stepSize=0.05`, `subsamplingRate=0.8`, `seed=42`), el modelo fue reentrenado sobre `TRAIN` (`5,627` filas) de `gs://ransa-big-data-2026-lake/gold/dataset_modelado_final_2026/`, utilizando `CLASS_WEIGHT`. La evaluación final se realizó una sola vez sobre `TEST`, compuesto por `1,431` filas: `145` positivos reales y `1,286` negativos reales.

* **Prevención de fuga de información:** `ID_TRAMO` y `RUTA_JOIN` se excluyeron del vector `features` utilizado por el modelo y se conservaron únicamente para fines de trazabilidad.

* **Artefactos generados:** el modelo final, las predicciones de `TEST` y el reporte de métricas fueron almacenados en `gs://ransa-big-data-2026-lake/models/kiara/`, bajo los artefactos `gbt_model_final`, `test_predictions` y `metrics_report`.

* **Criterio principal de evaluación:** debido al desbalance de la variable objetivo, se utiliza **PR-AUC** como métrica principal para la comparación entre modelos. También se reportan ROC-AUC, Precision, Recall, F1-Score, Accuracy y matriz de confusión.

---

## 2. Configuración seleccionada

La configuración con mejor desempeño sobre `VALIDATION` fue:

| Parámetro | Valor |
| :--- | :---: |
| `maxIter` | 50 |
| `maxDepth` | 6 |
| `stepSize` | 0.05 |
| `subsamplingRate` | 0.8 |
| `seed` | 42 |

Esta configuración fue seleccionada únicamente utilizando `FIT` y `VALIDATION`.

El conjunto `TEST` no fue utilizado durante la selección de hiperparámetros.

---

## 3. Resultados en `VALIDATION` y `TEST`

| Escenario | PR-AUC | ROC-AUC | Precision | Recall | F1-Score | Accuracy | Matriz (`TP/FP/FN/TN`) |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| **VALIDATION — configuración ganadora** | 0.2050 | 0.6706 | 0.2418 | 0.3190 | 0.2751 | 0.8268 | — |
| **TEST — GBTClassifier** | **0.1730** | **0.6342** | **0.1853** | **0.3310** | **0.2376** | **0.7848** | `48 / 211 / 97 / 1075` |
| **TEST — Baseline mayoritario (siempre 0)** | N/A | N/A | 0.0000 | 0.0000 | 0.0000 | **0.8987** | `0 / 0 / 145 / 1286` |

> **Nota sobre el baseline:** PR-AUC y ROC-AUC no se reportan para el baseline mayoritario en este documento. El baseline se utiliza únicamente como referencia de clasificación al predecir todos los registros como clase `0`. Sus métricas relevantes son Accuracy, Precision, Recall, F1 y matriz de confusión.

---

## 4. Interpretación de resultados

El modelo GBT obtuvo un **PR-AUC de 0.1730** y un **ROC-AUC de 0.6342** sobre el conjunto `TEST`.

La matriz de confusión fue:

```text
TP = 48
FP = 211
FN = 97
TN = 1075
```

Por lo tanto, el modelo identificó correctamente `48` de los `145` tramos afectados presentes en `TEST`, obteniendo un **Recall de 0.3310**.

La Precision fue de `0.1853`, lo que indica que una parte importante de los tramos clasificados como afectados correspondió a falsos positivos.

El F1-Score obtenido fue de `0.2376`.

Aunque el baseline mayoritario obtiene una Accuracy superior (`0.8987`), este resultado se debe al desbalance de clases y a que predice todos los registros como clase `0`.

El baseline presenta:

```text
Precision = 0
Recall    = 0
F1        = 0
```

por lo que no detecta ningún tramo realmente afectado.

Por esta razón, la Accuracy no debe utilizarse de manera aislada para decidir el mejor modelo.

---

## 5. Comparación VALIDATION → TEST

El rendimiento disminuyó al pasar de `VALIDATION` a `TEST`.

```text
PR-AUC:
0.2050 → 0.1730

ROC-AUC:
0.6706 → 0.6342

F1:
0.2751 → 0.2376
```

Esta disminución indica que el modelo presenta menor capacidad de generalización sobre las rutas reservadas para la evaluación final.

Sin embargo, el modelo mantiene capacidad para detectar parte de los tramos afectados, a diferencia del baseline mayoritario.

---

## 6. Consideraciones sobre el score del modelo

El modelo fue entrenado utilizando pesos de clase para compensar el desbalance existente entre tramos afectados y no afectados.

Por esta razón, los valores generados por el modelo no deben interpretarse automáticamente como probabilidades calibradas de afectación.

En las etapas posteriores del proyecto se recomienda referirse a estos valores como:

```text
score de riesgo estimado
```

o:

```text
puntaje de riesgo
```

salvo que posteriormente se implemente un procedimiento explícito de calibración.

---

## 7. Conclusión

El `GBTClassifier` logró detectar tramos afectados que el baseline mayoritario no identifica, aunque su rendimiento sobre `TEST` fue inferior al observado durante `VALIDATION`.

Su resultado final principal es:

```text
PR-AUC = 0.1730
```

Este resultado no debe evaluarse de forma aislada.

La selección del modelo definitivo del proyecto se realizará únicamente después de comparar el desempeño final de:

```text
Logistic Regression
Random Forest
Gradient-Boosted Trees
Decision Tree
```

utilizando el mismo conjunto `TEST` y priorizando **PR-AUC** como métrica principal.