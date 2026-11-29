-- 05_create_dashboard_map_views.sql
-- Vistas geoespaciales para Looker Studio.
-- Convierte WKT (STRING) a GEOGRAPHY para que Google Maps pueda
-- representar los tramos reales de la Red Vial Nacional.

CREATE OR REPLACE VIEW
`ransa-big-data-2026.ransa_gold_analytics.vw_mapa_riesgo_tramos` AS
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
  SAFE.ST_GEOGFROMTEXT(GEOMETRIA_WKT) AS GEOGRAFIA
FROM
  `ransa-big-data-2026.ransa_gold_analytics.hecho_riesgo_tramo`
WHERE
  SAFE.ST_GEOGFROMTEXT(GEOMETRIA_WKT) IS NOT NULL;


CREATE OR REPLACE VIEW
`ransa-big-data-2026.ransa_gold_analytics.vw_mapa_ruta_recomendada` AS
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
  SAFE.ST_GEOGFROMTEXT(d.GEOMETRIA_WKT) AS GEOGRAFIA
FROM
  `ransa-big-data-2026.ransa_gold_analytics.rutas_recomendadas_detalle` AS d
JOIN
  `ransa-big-data-2026.ransa_gold_analytics.rutas_recomendadas` AS r
USING (SCENARIO)
WHERE
  r.IS_RECOMMENDED = 1
  AND SAFE.ST_GEOGFROMTEXT(d.GEOMETRIA_WKT) IS NOT NULL;
