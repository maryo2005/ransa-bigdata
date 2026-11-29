-- 02_route_summary.sql
-- Resumen ejecutivo de riesgo y longitud acumulada por corredor vial

CREATE OR REPLACE VIEW `ransa-big-data-2026.ransa_gold_analytics.vw_resumen_corredores` AS
SELECT
  RUTA_JOIN,
  COUNT(*) AS TOTAL_TRAMOS,
  ROUND(SUM(COALESCE(LONGITUD_KM, 0)), 2) AS DISTANCIA_TOTAL_KM,
  ROUND(AVG(SCORE_RIESGO), 4) AS SCORE_RIESGO_PROMEDIO,
  ROUND(MAX(SCORE_RIESGO), 4) AS SCORE_RIESGO_MAXIMO,
  COUNTIF(NIVEL_RIESGO = 'ALTO') AS TRAMOS_ALTO_RIESGO
FROM `ransa-big-data-2026.ransa_gold_analytics.hecho_riesgo_tramo`
GROUP BY RUTA_JOIN
ORDER BY SCORE_RIESGO_PROMEDIO DESC;
