-- 01_create_views.sql
-- Vistas analíticas sobre el dataset ransa_gold_analytics en BigQuery

CREATE OR REPLACE VIEW `ransa-big-data-2026.ransa_gold_analytics.vw_tramos_criticos` AS
SELECT
  ID_TRAMO,
  RUTA_JOIN,
  DEPARTAMENTO,
  LONGITUD_KM,
  SCORE_RIESGO,
  NIVEL_RIESGO,
  PREDICCION
FROM `ransa-big-data-2026.ransa_gold_analytics.hecho_riesgo_tramo`
WHERE NIVEL_RIESGO = 'ALTO'
ORDER BY SCORE_RIESGO DESC;
