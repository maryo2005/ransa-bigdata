-- 02_route_summary.sql
-- Resumen de exposición y riesgo por ruta/corredor de la Red Vial Nacional.

CREATE OR REPLACE VIEW
`ransa-big-data-2026.ransa_gold_analytics.vw_resumen_corredores` AS
SELECT
  RUTA_JOIN,
  COUNT(*) AS TOTAL_TRAMOS,
  ROUND(SUM(LONGITUD_KM), 2) AS DISTANCIA_TOTAL_KM,
  ROUND(AVG(RISK_SCORE), 4) AS RISK_SCORE_PROMEDIO,
  ROUND(MAX(RISK_SCORE), 4) AS RISK_SCORE_MAXIMO,
  COUNTIF(MODEL_PREDICTION = 1) AS TRAMOS_PREDICCION_AFECTACION,
  ROUND(
    100 * SAFE_DIVIDE(
      COUNTIF(MODEL_PREDICTION = 1),
      COUNT(*)
    ),
    2
  ) AS PCT_TRAMOS_PREDICCION_AFECTACION
FROM
`ransa-big-data-2026.ransa_gold_analytics.hecho_riesgo_tramo`
GROUP BY
  RUTA_JOIN
ORDER BY
  RISK_SCORE_PROMEDIO DESC;
