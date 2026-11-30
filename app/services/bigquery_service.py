"""bigquery_service.py

Servicio de acceso analítico en vivo a Google BigQuery
(`ransa-big-data-2026.ransa_gold_analytics`, región `southamerica-west1`)
con caché en memoria y manejo estructurado de errores.
"""

import logging
from pathlib import Path
import time
from typing import Any

import yaml

try:
    from google.cloud import bigquery
except ImportError:  # pragma: no cover
    bigquery = None  # type: ignore[assignment]


logger = logging.getLogger(__name__)

DEFAULT_CONFIG_PATH = Path(__file__).resolve().parents[2] / "config" / "project_config.yaml"


class BigQueryServiceError(RuntimeError):
    """Error controlado al inicializar o consultar Google BigQuery."""


def cargar_configuracion_bigquery(config_path: Path | str | None = None) -> dict[str, Any]:
    ruta = Path(config_path) if config_path is not None else DEFAULT_CONFIG_PATH
    try:
        with ruta.open("r", encoding="utf-8") as f:
            cfg = yaml.safe_load(f) or {}
    except Exception as exc:
        logger.warning("No se pudo leer %s (%s). Usando valores por defecto.", ruta, exc)
        cfg = {}

    gcp_cfg = cfg.get("gcp") or {}
    bq_cfg = cfg.get("bigquery") or {}
    tables_cfg = bq_cfg.get("tables") or {}
    views_cfg = bq_cfg.get("views") or {}

    return {
        "project_id": gcp_cfg.get("project_id", "ransa-big-data-2026"),
        "dataset_id": bq_cfg.get("dataset_id", "ransa_gold_analytics"),
        "location": bq_cfg.get("location", "southamerica-west1"),
        "tables": {
            "fact_segment_risk": tables_cfg.get("fact_segment_risk", "hecho_riesgo_tramo"),
            "route_recommendations": tables_cfg.get(
                "route_recommendations", "rutas_recomendadas"
            ),
            "route_recommendations_detail": tables_cfg.get(
                "route_recommendations_detail", "rutas_recomendadas_detalle"
            ),
            "route_summary": tables_cfg.get("route_summary", "resumen_rutas"),
        },
        "views": {
            "segment_risk": views_cfg.get("segment_risk", "vw_tramos_riesgo"),
            "route_comparison": views_cfg.get("route_comparison", "vw_comparacion_rutas"),
            "recommended_route_detail": views_cfg.get(
                "recommended_route_detail", "vw_ruta_recomendada_detalle"
            ),
            "corridor_summary": views_cfg.get("corridor_summary", "vw_resumen_corredores"),
        },
    }


class BigQueryService:
    def __init__(
        self,
        project_id: str | None = None,
        dataset_id: str | None = None,
        location: str | None = None,
        config_path: Path | str | None = None,
        cache_ttl_seconds: int = 600,
    ) -> None:
        cfg = cargar_configuracion_bigquery(config_path=config_path)
        self.project_id: str = project_id or cfg["project_id"]
        self.dataset_id: str = dataset_id or cfg["dataset_id"]
        self.location: str = location or cfg["location"]
        self.tables: dict[str, str] = cfg["tables"]
        self.views: dict[str, str] = cfg["views"]
        self.cache_ttl_seconds: int = cache_ttl_seconds
        self._client: Any = None
        self._cache: dict[tuple[Any, ...], tuple[float, Any]] = {}

    def limpiar_cache(self) -> None:
        self._cache.clear()

    def _obtener_cache(self, key: tuple[Any, ...]) -> tuple[bool, Any]:
        if self.cache_ttl_seconds <= 0 or key not in self._cache:
            return False, None
        ts, val = self._cache[key]
        if (time.monotonic() - ts) > self.cache_ttl_seconds:
            self._cache.pop(key, None)
            return False, None
        return True, val

    def _guardar_cache(self, key: tuple[Any, ...], valor: Any) -> Any:
        if self.cache_ttl_seconds > 0:
            self._cache[key] = (time.monotonic(), valor)
        return valor

    @property
    def client(self) -> Any:
        if self._client is None:
            if bigquery is None:
                raise BigQueryServiceError(
                    "El paquete 'google-cloud-bigquery' no está instalado en este entorno."
                )
            try:
                self._client = bigquery.Client(
                    project=self.project_id,
                    location=self.location,
                )
            except Exception as exc:
                raise BigQueryServiceError(
                    f"No fue posible inicializar el cliente de BigQuery para el proyecto "
                    f"'{self.project_id}' en la región '{self.location}': {exc}"
                ) from exc
        return self._client

    def _crear_job_config(self, parametros: list[tuple[str, str, Any]] | None = None) -> Any:
        if not parametros or bigquery is None:
            return None
        query_params = [
            bigquery.ScalarQueryParameter(nombre, tipo_bq, valor)
            for nombre, tipo_bq, valor in parametros
        ]
        return bigquery.QueryJobConfig(query_parameters=query_params)

    def _ejecutar_consulta(
        self,
        query: str,
        job_config: Any = None,
    ) -> list[dict[str, Any]]:
        try:
            query_job = self.client.query(
                query,
                job_config=job_config,
                location=self.location,
            )
            rows = query_job.result()
            return [dict(row) for row in rows]
        except BigQueryServiceError:
            raise
        except Exception as exc:
            logger.error("Error ejecutando consulta BigQuery en %s: %s", self.location, exc)
            raise BigQueryServiceError(
                f"Error al consultar BigQuery ({self.project_id}.{self.dataset_id}, "
                f"location={self.location}): {exc}"
            ) from exc

    def obtener_resumen_red(self) -> dict[str, Any]:
        cache_key = ("obtener_resumen_red",)
        hit, cached = self._obtener_cache(cache_key)
        if hit:
            return cached

        vista = self.views["segment_risk"]
        query = f"""
            SELECT
              COUNT(*) AS total_tramos,
              COUNT(DISTINCT RUTA_JOIN) AS total_rutas,
              COUNT(DISTINCT DEPARTAMENTO) AS total_departamentos,
              ROUND(AVG(RISK_SCORE), 4) AS risk_score_promedio,
              ROUND(MAX(RISK_SCORE), 4) AS risk_score_maximo,
              COUNTIF(MODEL_PREDICTION = 1) AS tramos_prediccion_afectacion
            FROM `{self.project_id}.{self.dataset_id}.{vista}`
        """
        filas = self._ejecutar_consulta(query)
        resumen = filas[0] if filas else {
            "total_tramos": 0,
            "total_rutas": 0,
            "total_departamentos": 0,
            "risk_score_promedio": 0.0,
            "risk_score_maximo": 0.0,
            "tramos_prediccion_afectacion": 0,
        }
        return self._guardar_cache(cache_key, resumen)

    def listar_rutas_recomendadas(self, limite: int = 50) -> list[dict[str, Any]]:
        cache_key = ("listar_rutas_recomendadas", int(limite))
        hit, cached = self._obtener_cache(cache_key)
        if hit:
            return cached

        vista = self.views["route_comparison"]
        query = f"""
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
            FROM `{self.project_id}.{self.dataset_id}.{vista}`
            ORDER BY TOTAL_DISTANCE_KM ASC
            LIMIT @limite
        """
        job_config = self._crear_job_config([("limite", "INT64", int(limite))])
        res = self._ejecutar_consulta(query, job_config=job_config)
        return self._guardar_cache(cache_key, res)

    def listar_comparacion_rutas(self, limite: int = 50) -> list[dict[str, Any]]:
        """Alias compatible que delega a listar_rutas_recomendadas()."""
        return self.listar_rutas_recomendadas(limite=limite)

    def listar_tramos_mapa(
        self,
        ruta: str | None = None,
        departamento: str | None = None,
        nivel_riesgo: str | None = None,
        prediccion: int | None = None,
        limite: int = 2000,
    ) -> list[dict[str, Any]]:
        cache_key = (
            "listar_tramos_mapa",
            ruta or "",
            departamento or "",
            nivel_riesgo or "",
            "" if prediccion is None else int(prediccion),
            int(limite),
        )
        hit, cached = self._obtener_cache(cache_key)
        if hit:
            return cached

        vista = self.views["segment_risk"]
        condiciones = ["1 = 1"]
        parametros: list[tuple[str, str, Any]] = []

        if ruta:
            condiciones.append("(RUTA_JOIN = @ruta OR CODIGO_RUTA = @ruta)")
            parametros.append(("ruta", "STRING", str(ruta)))

        if departamento:
            condiciones.append("UPPER(TRIM(DEPARTAMENTO)) = UPPER(TRIM(@departamento))")
            parametros.append(("departamento", "STRING", str(departamento)))

        if nivel_riesgo:
            nivel = str(nivel_riesgo).strip().upper()
            if nivel in {"ALTO", "MAYOR"}:
                condiciones.append("RISK_SCORE >= 0.60")
            elif nivel in {"MEDIO", "INTERMEDIO"}:
                condiciones.append("RISK_SCORE >= 0.35 AND RISK_SCORE < 0.60")
            elif nivel in {"BAJO", "MENOR"}:
                condiciones.append("RISK_SCORE < 0.35")

        if prediccion is not None:
            condiciones.append("MODEL_PREDICTION = @prediccion")
            parametros.append(("prediccion", "INT64", int(prediccion)))

        parametros.append(("limite", "INT64", int(limite)))
        where_sql = " AND ".join(condiciones)

        query = f"""
            SELECT
              ID_TRAMO,
              RUTA_JOIN,
              CODIGO_RUTA,
              COALESCE(CODIGO_RUTA, RUTA_JOIN) AS RUTA_NORMALIZADA,
              DEPARTAMENTO,
              LONGITUD_KM,
              RISK_SCORE,
              MODEL_PREDICTION,
              MODEL_NAME,
              LAT_INICIO,
              LON_INICIO,
              LAT_FIN,
              LON_FIN,
              ST_ASTEXT(ST_SIMPLIFY(SAFE.ST_GEOGFROMTEXT(GEOMETRIA_WKT), 2500)) AS GEOMETRIA_WKT
            FROM `{self.project_id}.{self.dataset_id}.{vista}`
            WHERE {where_sql}
            ORDER BY RISK_SCORE DESC
            LIMIT @limite
        """
        job_config = self._crear_job_config(parametros)
        res = self._ejecutar_consulta(query, job_config=job_config)
        return self._guardar_cache(cache_key, res)

    def listar_catalogos_filtros(self) -> dict[str, list[str]]:
        cache_key = ("listar_catalogos_filtros",)
        hit, cached = self._obtener_cache(cache_key)
        if hit:
            return cached

        vista = self.views["segment_risk"]
        q_rutas = f"""
            SELECT DISTINCT COALESCE(RUTA_JOIN, CODIGO_RUTA) AS RUTA
            FROM `{self.project_id}.{self.dataset_id}.{vista}`
            WHERE COALESCE(RUTA_JOIN, CODIGO_RUTA) IS NOT NULL
            ORDER BY RUTA ASC
        """
        q_deps = f"""
            SELECT DISTINCT DEPARTAMENTO
            FROM `{self.project_id}.{self.dataset_id}.{vista}`
            WHERE DEPARTAMENTO IS NOT NULL AND TRIM(DEPARTAMENTO) != ''
            ORDER BY DEPARTAMENTO ASC
        """
        rutas = [str(r["RUTA"]) for r in self._ejecutar_consulta(q_rutas) if r.get("RUTA")]
        deps = [
            str(d["DEPARTAMENTO"])
            for d in self._ejecutar_consulta(q_deps)
            if d.get("DEPARTAMENTO")
        ]
        res = {"rutas": rutas, "departamentos": deps}
        return self._guardar_cache(cache_key, res)

    def obtener_detalle_ruta_recomendada(self) -> list[dict[str, Any]]:
        cache_key = ("obtener_detalle_ruta_recomendada",)
        hit, cached = self._obtener_cache(cache_key)
        if hit:
            return cached

        tabla_detalle = self.tables["route_recommendations_detail"]
        vista_detalle = self.views["recommended_route_detail"]

        query_tabla = f"""
            SELECT
              SCENARIO,
              SEQUENCE,
              ID_TRAMO,
              NODE_FROM,
              NODE_TO,
              RUTA_JOIN,
              DEPARTAMENTO,
              LONGITUD_KM,
              RISK_SCORE,
              RISK_EXPOSURE,
              ST_ASTEXT(ST_SIMPLIFY(SAFE.ST_GEOGFROMTEXT(GEOMETRIA_WKT), 500)) AS GEOMETRIA_WKT
            FROM `{self.project_id}.{self.dataset_id}.{tabla_detalle}`
            WHERE SCENARIO IN ('BALANCED', 'SHORTEST', 'RISK_PRIORITY')
            ORDER BY SCENARIO ASC, SEQUENCE ASC
        """
        try:
            res = self._ejecutar_consulta(query_tabla)
            return self._guardar_cache(cache_key, res)
        except BigQueryServiceError:
            query_vista = f"""
                SELECT
                  SCENARIO,
                  SEQUENCE,
                  ID_TRAMO,
                  NODE_FROM,
                  NODE_TO,
                  RUTA_JOIN,
                  DEPARTAMENTO,
                  LONGITUD_KM,
                  RISK_SCORE,
                  RISK_EXPOSURE,
                  ST_ASTEXT(ST_SIMPLIFY(SAFE.ST_GEOGFROMTEXT(GEOMETRIA_WKT), 500)) AS GEOMETRIA_WKT
                FROM `{self.project_id}.{self.dataset_id}.{vista_detalle}`
                ORDER BY SEQUENCE ASC
            """
            res = self._ejecutar_consulta(query_vista)
            return self._guardar_cache(cache_key, res)

    def listar_corredores_riesgo(self, limite: int = 20) -> list[dict[str, Any]]:
        cache_key = ("listar_corredores_riesgo", int(limite))
        hit, cached = self._obtener_cache(cache_key)
        if hit:
            return cached

        vista = self.views["corridor_summary"]
        query = f"""
            SELECT
              RUTA_JOIN,
              TOTAL_TRAMOS,
              DISTANCIA_TOTAL_KM,
              RISK_SCORE_PROMEDIO,
              RISK_SCORE_MAXIMO,
              TRAMOS_PREDICCION_AFECTACION,
              PCT_TRAMOS_PREDICCION_AFECTACION
            FROM `{self.project_id}.{self.dataset_id}.{vista}`
            ORDER BY RISK_SCORE_PROMEDIO DESC
            LIMIT @limite
        """
        job_config = self._crear_job_config([("limite", "INT64", int(limite))])
        res = self._ejecutar_consulta(query, job_config=job_config)
        return self._guardar_cache(cache_key, res)

    def listar_resumen_corredores(self, limite: int = 20) -> list[dict[str, Any]]:
        """Alias compatible que delega a listar_corredores_riesgo()."""
        return self.listar_corredores_riesgo(limite=limite)

    def obtener_tramo_por_id(self, id_tramo: int | str) -> dict[str, Any] | None:
        clave_str = str(id_tramo).strip()
        if not clave_str:
            return None

        cache_key = ("obtener_tramo_por_id", clave_str)
        hit, cached = self._obtener_cache(cache_key)
        if hit:
            return cached

        vista = self.views["segment_risk"]
        query = f"""
            SELECT
              ID_TRAMO,
              RUTA_JOIN,
              CODIGO_RUTA,
              COALESCE(CODIGO_RUTA, RUTA_JOIN) AS RUTA_NORMALIZADA,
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
            FROM `{self.project_id}.{self.dataset_id}.{vista}`
            WHERE CAST(ID_TRAMO AS STRING) = @id_tramo
            LIMIT 1
        """
        job_config = self._crear_job_config([("id_tramo", "STRING", clave_str)])
        filas = self._ejecutar_consulta(query, job_config=job_config)
        tramo = filas[0] if filas else None
        return self._guardar_cache(cache_key, tramo)

    def listar_indice_tramos(self, limite: int = 300) -> list[dict[str, Any]]:
        cache_key = ("listar_indice_tramos", int(limite))
        hit, cached = self._obtener_cache(cache_key)
        if hit:
            return cached

        vista = self.views["segment_risk"]
        query = f"""
            SELECT
              ID_TRAMO,
              COALESCE(RUTA_JOIN, CODIGO_RUTA) AS RUTA_JOIN,
              CODIGO_RUTA,
              DEPARTAMENTO,
              LONGITUD_KM,
              RISK_SCORE,
              MODEL_PREDICTION
            FROM `{self.project_id}.{self.dataset_id}.{vista}`
            ORDER BY RISK_SCORE DESC, ID_TRAMO ASC
            LIMIT @limite
        """
        job_config = self._crear_job_config([("limite", "INT64", int(limite))])
        res = self._ejecutar_consulta(query, job_config=job_config)
        return self._guardar_cache(cache_key, res)
