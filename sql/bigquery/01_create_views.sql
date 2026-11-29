-- 01_create_views.sql
-- Vistas analíticas finales para consumo en BigQuery / Looker Studio.

CREATE OR REPLACE VIEW
`ransa-big-data-2026.ransa_gold_analytics.vw_tramos_riesgo` AS
SELECT
  ID_TRAMO,
  RUTA_JOIN,
  CODIGO_RUTA,
  DEPARTAMENTO,
  LONGITUD_KM,
  RISK_SCORE,
  MODEL_PREDICTION,
  MODEL_NAME,
  LAT_INICIO,
  LON_INICIO,
  LAT_FIN,
  LON_FIN,
  GEOMETRIA_WKT
FROM
`ransa-big-data-2026.ransa_gold_analytics.hecho_riesgo_tramo`;


CREATE OR REPLACE VIEW
`ransa-big-data-2026.ransa_gold_analytics.vw_comparacion_rutas` AS
SELECT
  SCENARIO,
  ORIGIN_NODE,
  DESTINATION_NODE,
  TOTAL_DISTANCE_KM,
  TOTAL_RISK_EXPOSURE,
  WEIGHTED_RISK_SCORE,
  N_SEGMENTS,
  DISTANCE_INCREASE_PCT,
  EXPOSURE_REDUCTION_PCT,
  IS_RECOMMENDED
FROM
`ransa-big-data-2026.ransa_gold_analytics.rutas_recomendadas`;


CREATE OR REPLACE VIEW
`ransa-big-data-2026.ransa_gold_analytics.vw_ruta_recomendada_detalle` AS
SELECT
  d.SCENARIO,
  d.SEQUENCE,
  d.ID_TRAMO,
  d.NODE_FROM,
  d.NODE_TO,
  d.RUTA_JOIN,
  d.DEPARTAMENTO,
  d.LONGITUD_KM,
  d.RISK_SCORE,
  d.RISK_EXPOSURE,
  d.GEOMETRIA_WKT
FROM
`ransa-big-data-2026.ransa_gold_analytics.rutas_recomendadas_detalle` AS d
JOIN
`ransa-big-data-2026.ransa_gold_analytics.rutas_recomendadas` AS r
USING (SCENARIO)
WHERE r.IS_RECOMMENDED = 1;
