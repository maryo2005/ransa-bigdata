# Modelado predictivo con Árbol de Decisión (`DecisionTreeClassifier`) — Álvaro

## 1. Metodología, particiones y reglas de control

- **Selección de hiperparámetros y umbral:** entrenamiento sobre `FIT` (`4,501` filas) de `gs://ransa-big-data-2026-lake/gold/dataset_tuning_fit_validation_2026/`, utilizando `CLASS_WEIGHT_TUNING`. La mejor configuración (`CONFIG_ID = 7`) se eligió mediante **PR-AUC** (`areaUnderPR`) sobre `VALIDATION` (`1,126` filas), seguida del ajuste de umbral óptimo (`THRESHOLD = 0.60`) sobre el mismo `VALIDATION`, sin tocar el conjunto `TEST`.
- **Entrenamiento final y evaluación única:** congelada la configuración ganadora (`maxDepth=5`, `minInstancesPerNode=5`, `impurity="gini"`, `threshold=0.60`), el árbol se reentrenó sobre la totalidad de `TRAIN` (`5,627` filas) de `gs://ransa-big-data-2026-lake/gold/dataset_modelado_final_2026/` usando `CLASS_WEIGHT` y se evaluó una única vez sobre `TEST` (`1,431` filas: `145` positivos reales y `1,286` negativos reales).
- **Prevención de fuga de información:** el particionamiento por grupos (`RUTA_JOIN`) garantiza cero rutas compartidas entre `FIT`, `VALIDATION` y `TEST`. Los identificadores `ID_TRAMO` y `RUTA_JOIN` están excluidos del vector de `38` features.
- **Scripts asociados:**
  - Tuning: `src/modeling/decision_tree/38_tune_decision_tree.py`
  - Entrenamiento final y evaluación: `src/modeling/decision_tree/39_fit_final_decision_tree_and_test.py`
- **Evidencias locales:** capturas completas de consola y métricas estructuradas en `evidence/modeling/decision_tree/`.

---

## 2. Configuración seleccionada en `VALIDATION`

| Parámetro | Valor congelado |
| :--- | :---: |
| `maxDepth` | 5 |
| `minInstancesPerNode` | 5 |
| `impurity` | `gini` |
| `threshold` | 0.60 |
| Nodos del árbol final (`TRAIN`) | 43 |
| Profundidad efectiva | 5 |

---

## 3. Resultados en `VALIDATION` y `TEST`

| Escenario | PR-AUC | ROC-AUC | Precision | Recall | F1-Score | Accuracy | Matriz (`TP/FP/FN/TN`) |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| **VALIDATION (`threshold = 0.50`)** | 0.2446 | 0.7335 | 0.1776 | 0.7931 | 0.2902 | 0.6004 | `92 / 426 / 24 / 584` |
| **VALIDATION (`threshold = 0.60` óptimo)** | 0.2446 | 0.7335 | 0.3032 | 0.4914 | 0.3750 | 0.8313 | `57 / 131 / 59 / 879` |
| **TEST — DecisionTreeClassifier** | **0.1911** | **0.6318** | **0.1760** | **0.4552** | **0.2538** | **0.7289** | `66 / 309 / 79 / 977` |
| **TEST — Baseline mayoritario (siempre 0)** | N/A | N/A | 0.0000 | 0.0000 | 0.0000 | **0.8987** | `0 / 0 / 145 / 1286` |

---

## 4. Interpretación técnica

1. **Capacidad de detección sobre tramos críticos:** en `TEST`, el Árbol de Decisión detectó correctamente **`66` de los `145` tramos afectados** (`Recall = 45.52%`), superando ampliamente al baseline mayoritario (que no detecta ningún tramo riesgoso) y logrando una sensibilidad competitiva para planificación preventiva.
2. **Compromiso entre interpretabilidad y varianza:** con solo `5` niveles de profundidad (`43` nodos), el árbol produce reglas explícitas auditables por negocio; sin embargo, al ser un clasificador individual sin ensamblado (*bagging*), su `PR-AUC` cae de `0.2446` (`VALIDATION`) a `0.1911` (`TEST`) frente a rutas nuevas no vistas.
3. **Importancia de variables:** el árbol concentra el mayor poder discriminante en la feature índice `0` (`0.7787` de importancia relativa), complementada por atributos secundarios de infraestructura, siniestralidad histórica y flujo vehicular (`índices 18, 7, 24, 11, 14, 5`).
