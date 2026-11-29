# Diseño Analítico en BigQuery (`ransa_gold_analytics`)

> **Estado:** Diseño definido para publicación desde capa Gold (`gs://ransa-big-data-2026-lake/gold/`).

## 1. Propósito
Servir como capa analítica *serverless* de baja latencia sobre Google Cloud Platform (`southamerica-west1`) para consultar scores de riesgo por tramo, recomendaciones de rutas óptimas e indicadores logísticos desde Looker Studio y la aplicación interactiva (`app/`).

## 2. Dataset y Modelo de Tablas

- **Proyecto GCP:** `ransa-big-data-2026`
- **Dataset BigQuery:** `ransa_gold_analytics`
- **Ubicación:** `southamerica-west1`

### Tablas principales

| Tabla | Grano | Descripción | Columnas principales |
| :--- | :--- | :--- | :--- |
| `hecho_riesgo_tramo` | 1 fila por `ID_TRAMO` (`7,058` tramos) | Tabla de hechos con atributos viales, históricos y `SCORE_RIESGO` del modelo ganador | `ID_TRAMO`, `RUTA_JOIN`, `DEPARTAMENTO`, `LONGITUD_KM`, `SUPERFICIE`, `ESTADO_VIA`, `SCORE_RIESGO`, `NIVEL_RIESGO`, `PREDICCION_FINAL`, `AFECTACION_TRAMO` |
| `rutas_recomendadas` | 1 fila por alternativa `ORIGEN-DESTINO-RUTA` | Salida del optimizador multiobjetivo (distancia + riesgo) | `ORIGEN`, `DESTINO`, `RUTA`, `DISTANCIA_KM`, `RIESGO_PROMEDIO`, `RIESGO_MAXIMO`, `COSTO_RUTA`, `RANKING`, `RECOMENDADA` |
| `resumen_rutas` | 1 fila por `RUTA_JOIN` (`160` rutas) | Agregación ejecutiva por corredor vial | `RUTA_JOIN`, `TOTAL_TRAMOS`, `DISTANCIA_TOTAL_KM`, `TRAMOS_ALTO_RIESGO`, `SCORE_RIESGO_PROMEDIO`, `SCORE_RIESGO_MAX` |

## 3. Vistas SQL y Consumo
Los scripts en `sql/bigquery/` construyen vistas analíticas desacopladas para que el dashboard y `app/services/bigquery_service.py` consulten métricas preagregadas sin escanear particiones innecesarias.
