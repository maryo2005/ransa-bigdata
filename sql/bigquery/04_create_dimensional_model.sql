-- 04_create_dimensional_model.sql
-- Modelo dimensional lógico para la capa de consumo en BigQuery.

-- Dimensión de rutas
CREATE OR REPLACE VIEW
`ransa-big-data-2026.ransa_gold_analytics.dim_ruta` AS
SELECT
  RUTA_JOIN AS RUTA_ID,
  ANY_VALUE(CODIGO_RUTA) AS CODIGO_RUTA,
  COUNT(*) AS TOTAL_TRAMOS,
  ROUND(SUM(LONGITUD_KM), 2) AS LONGITUD_TOTAL_KM
FROM
`ransa-big-data-2026.ransa_gold_analytics.hecho_riesgo_tramo`
GROUP BY
  RUTA_JOIN;


-- Dimensión de departamentos
CREATE OR REPLACE VIEW
`ransa-big-data-2026.ransa_gold_analytics.dim_departamento` AS
SELECT DISTINCT
  DEPARTAMENTO AS DEPARTAMENTO_ID,
  DEPARTAMENTO
FROM
`ransa-big-data-2026.ransa_gold_analytics.hecho_riesgo_tramo`
WHERE
  DEPARTAMENTO IS NOT NULL;


-- Dimensión del modelo de Machine Learning
CREATE OR REPLACE VIEW
`ransa-big-data-2026.ransa_gold_analytics.dim_modelo` AS
SELECT DISTINCT
  MODEL_NAME AS MODELO_ID,
  MODEL_NAME
FROM
`ransa-big-data-2026.ransa_gold_analytics.hecho_riesgo_tramo`
WHERE
  MODEL_NAME IS NOT NULL;


-- Dimensión de escenarios de optimización
CREATE OR REPLACE VIEW
`ransa-big-data-2026.ransa_gold_analytics.dim_escenario` AS
SELECT
  SCENARIO AS ESCENARIO_ID,
  COST_FIELD,
  IS_RECOMMENDED
FROM
`ransa-big-data-2026.ransa_gold_analytics.rutas_recomendadas`;


-- Vista de hechos de riesgo por tramo.
-- Granularidad: una fila por ID_TRAMO.
CREATE OR REPLACE VIEW
`ransa-big-data-2026.ransa_gold_analytics.fact_riesgo_tramo` AS
SELECT
  ID_TRAMO,
  RUTA_JOIN AS RUTA_ID,
  DEPARTAMENTO AS DEPARTAMENTO_ID,
  MODEL_NAME AS MODELO_ID,
  LONGITUD_KM,
  RISK_SCORE,
  MODEL_PREDICTION,
  LAT_INICIO,
  LON_INICIO,
  LAT_FIN,
  LON_FIN,
  GEOMETRIA_WKT
FROM
`ransa-big-data-2026.ransa_gold_analytics.hecho_riesgo_tramo`;


-- Vista de hechos de optimización por escenario.
-- Granularidad: una fila por escenario origen-destino.
CREATE OR REPLACE VIEW
`ransa-big-data-2026.ransa_gold_analytics.fact_optimizacion_ruta` AS
SELECT
  SCENARIO AS ESCENARIO_ID,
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
