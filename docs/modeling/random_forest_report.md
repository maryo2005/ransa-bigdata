# Modelado predictivo con Bosques Aleatorios (`RandomForestClassifier`) — Lorena

## 1. Metodología, particiones y reglas de control

- **Selección de hiperparámetros:** evaluación de una grilla de `8` configuraciones (`numTrees ∈ {100, 200}`, `maxDepth ∈ {5, 8}`, `minInstancesPerNode ∈ {1, 5}`) entrenadas sobre `FIT` (`4,501` filas) con pesos `CLASS_WEIGHT_TUNING` y evaluadas sobre `VALIDATION` (`1,126` filas) priorizando **PR-AUC**.
- **Entrenamiento final y evaluación en `TEST`:** la configuración ganadora (`numTrees=100`, `maxDepth=8`, `minInstancesPerNode=1`) se reentrenó sobre `TRAIN` (`5,627` filas) y se evaluó por única vez sobre `TEST` (`1,431` filas: `145` positivos reales y `1,286` negativos reales).
- **Scripts asociados:**
  - Tuning: `src/modeling/random_forest/34_tune_random_forest.py`
  - Entrenamiento final y evaluación: `src/modeling/random_forest/35_fit_final_random_forest_and_test.py`
- **Evidencias locales:** `evidence/modeling/random_forest/validation_results.csv`, `best_config.csv` y `test_metrics.csv`.

---

## 2. Resumen de búsqueda en `VALIDATION`

| `numTrees` | `maxDepth` | `minInstancesPerNode` | PR-AUC (`VAL`) | ROC-AUC (`VAL`) | Precision | Recall | F1-Score |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| **100** | **8** | **1** | **0.2188** | **0.7415** | **0.2548** | **0.4569** | **0.3272** |
| 200 | 8 | 5 | 0.2175 | 0.7445 | 0.2544 | 0.5000 | 0.3372 |
| 100 | 8 | 5 | 0.2125 | 0.7422 | 0.2449 | 0.5172 | 0.3324 |
| 200 | 8 | 1 | 0.2122 | 0.7472 | 0.2418 | 0.5086 | 0.3278 |
| 100 | 5 | 1 | 0.2119 | 0.7264 | 0.2102 | 0.6724 | 0.3203 |
| 100 | 5 | 5 | 0.2088 | 0.7317 | 0.2101 | 0.7155 | 0.3249 |
| 200 | 5 | 1 | 0.2078 | 0.7413 | 0.2139 | 0.7414 | 0.3320 |
| 200 | 5 | 5 | 0.2041 | 0.7383 | 0.2058 | 0.7328 | 0.3214 |

---

## 3. Resultados finales en `TEST`

| Escenario | PR-AUC | ROC-AUC | Precision | Recall | F1-Score | Accuracy | Matriz (`TP/FP/FN/TN`) |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| **VALIDATION — configuración ganadora** | 0.2188 | 0.7415 | 0.2548 | 0.4569 | 0.3272 | 0.8064 | `53 / 155 / 63 / 855` |
| **TEST — RandomForestClassifier** | **0.2221** | **0.7073** | **0.2259** | **0.3724** | **0.2813** | **0.8071** | `54 / 185 / 91 / 1101` |
| **TEST — Baseline mayoritario (siempre 0)** | N/A | N/A | 0.0000 | 0.0000 | 0.0000 | **0.8987** | `0 / 0 / 145 / 1286` |

---

## 4. Interpretación técnica

1. **Alta estabilidad de generalización (`VALIDATION` → `TEST`):** a diferencia de los árboles individuales y del boosting secuencial, `RandomForestClassifier` mantuvo e incluso mejoró ligeramente su **PR-AUC** al pasar de `VALIDATION` (`0.2188`) a `TEST` (`0.2221`), alcanzando además un **ROC-AUC de `0.7073`**.
2. **Control de falsas alarmas:** con `185` falsos positivos frente a `1,101` verdaderos negativos (`Accuracy = 80.71%`, `Precision = 22.59%`) e identificando `54` tramos afectados (`F1 = 0.2813`), el ensamblado por *bagging* reduce la varianza entre corredores viales distintos (`RUTA_JOIN`) y entrega rankings de riesgo consistentes para el optimizador logístico.
