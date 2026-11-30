"""bigquery_service.py

Servicio de acceso analítico a BigQuery para consultar tramos puntuados,
comparación de escenarios de ruta y resúmenes de corredores desde las vistas
oficiales configuradas en config/project_config.yaml.
"""

import logging
from pathlib import Path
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
    views_cfg = bq_cfg.get("views") or {}

    return {
        "project_id": gcp_cfg.get("project_id", "ransa-big-data-2026"),
        "dataset_id": bq_cfg.get("dataset_id", "ransa_gold_analytics"),
        "location": bq_cfg.get("location", "southamerica-west1"),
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
    ) -> None:
        cfg = cargar_configuracion_bigquery(config_path=config_path)
        self.project_id: str = project_id or cfg["project_id"]
        self.dataset_id: str = dataset_id or cfg["dataset_id"]
        self.location: str = location or cfg["location"]
        self.views: dict[str, str] = cfg["views"]
        self._client: Any = None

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

    def listar_comparacion_rutas(self, limite: int = 50) -> list[dict[str, Any]]:
        vista = self.views["route_comparison"]
        query = f"""
            SELECT
              SCENARIO,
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
        job_config = None
        if bigquery is not None:
            job_config = bigquery.QueryJobConfig(
                query_parameters=[
                    bigquery.ScalarQueryParameter("limite", "INT64", int(limite))
                ]
            )
        return self._ejecutar_consulta(query, job_config=job_config)

    def listar_rutas_recomendadas(self, limite: int = 50) -> list[dict[str, Any]]:
        """Alias compatible que delega a vw_comparacion_rutas."""
        return self.listar_comparacion_rutas(limite=limite)

    def listar_resumen_corredores(self, limite: int = 20) -> list[dict[str, Any]]:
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
        job_config = None
        if bigquery is not None:
            job_config = bigquery.QueryJobConfig(
                query_parameters=[
                    bigquery.ScalarQueryParameter("limite", "INT64", int(limite))
                ]
            )
        return self._ejecutar_consulta(query, job_config=job_config)
