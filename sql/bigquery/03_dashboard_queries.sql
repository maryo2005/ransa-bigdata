-- 03_dashboard_queries.sql
-- Consultas finales para Looker Studio y la interfaz logística.

-- 1. KPIs globales de la Red Vial Nacional evaluada.
SELECT
  COUNT(*) AS total_tramos_evaluados,
  COUNT(DISTINCT RUTA_JOIN) AS total_rutas,
  COUNTIF(MODEL_PREDICTION = 1) AS tramos_prediccion_afectacion,
  ROUND(AVG(RISK_SCORE), 4) AS risk_score_promedio,
  ROUND(MAX(RISK_SCORE), 4) AS risk_score_maximo
FROM
`ransa-big-data-2026.ransa_gold_analytics.hecho_riesgo_tramo`;


-- 2. Comparación de escenarios para el mismo origen-destino.
SELECT
  SCENARIO,
  ROUND(TOTAL_DISTANCE_KM, 2) AS distancia_km,
  ROUND(TOTAL_RISK_EXPOSURE, 4) AS exposicion_riesgo,
  ROUND(WEIGHTED_RISK_SCORE, 4) AS risk_score_ponderado,
  N_SEGMENTS AS cantidad_tramos,
  ROUND(DISTANCE_INCREASE_PCT, 2) AS incremento_distancia_pct,
  ROUND(EXPOSURE_REDUCTION_PCT, 2) AS reduccion_exposicion_pct,
  IS_RECOMMENDED
FROM
`ransa-big-data-2026.ransa_gold_analytics.rutas_recomendadas`
ORDER BY
  TOTAL_DISTANCE_KM;


-- 3. Ruta recomendada para visualización geográfica.
SELECT
  SEQUENCE,
  ID_TRAMO,
  RUTA_JOIN,
  DEPARTAMENTO,
  ROUND(LONGITUD_KM, 3) AS longitud_km,
  ROUND(RISK_SCORE, 4) AS risk_score,
  ROUND(RISK_EXPOSURE, 4) AS risk_exposure,
  GEOMETRIA_WKT
FROM
`ransa-big-data-2026.ransa_gold_analytics.vw_ruta_recomendada_detalle`
ORDER BY
  SEQUENCE;


-- 4. Corredores con mayor score de riesgo promedio.
SELECT
  RUTA_JOIN,
  TOTAL_TRAMOS,
  DISTANCIA_TOTAL_KM,
  RISK_SCORE_PROMEDIO,
  RISK_SCORE_MAXIMO,
  TRAMOS_PREDICCION_AFECTACION,
  PCT_TRAMOS_PREDICCION_AFECTACION
FROM
`ransa-big-data-2026.ransa_gold_analytics.vw_resumen_corredores`
ORDER BY
  RISK_SCORE_PROMEDIO DESC
LIMIT 20;
