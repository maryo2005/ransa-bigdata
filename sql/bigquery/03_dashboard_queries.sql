-- 03_dashboard_queries.sql
-- Consultas principales utilizadas por Looker Studio y la interfaz logística

-- 1. KPIs globales de la Red Vial Nacional evaluada
SELECT
  COUNT(*) AS total_tramos_evaluados,
  COUNT(DISTINCT RUTA_JOIN) AS total_rutas,
  COUNTIF(NIVEL_RIESGO = 'ALTO') AS tramos_alto_riesgo,
  ROUND(AVG(SCORE_RIESGO), 4) AS riesgo_promedio_nacional
FROM `ransa-big-data-2026.ransa_gold_analytics.hecho_riesgo_tramo`;

-- 2. Ranking de rutas recomendadas por menor costo multiobjetivo
SELECT
  RUTA_JOIN,
  ROUND(DISTANCIA_KM, 2) AS distancia_km,
  ROUND(RIESGO_PROMEDIO, 4) AS riesgo_promedio,
  ROUND(COSTO_RUTA, 4) AS costo_compuesto,
  RANKING,
  RECOMENDADA
FROM `ransa-big-data-2026.ransa_gold_analytics.rutas_recomendadas`
ORDER BY RANKING ASC;
