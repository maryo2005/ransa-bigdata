"""bigquery_service.py

Servicio de acceso analítico a BigQuery para consultar tramos puntuados
y recomendaciones de rutas desde la interfaz final.
"""

from google.cloud import bigquery


class BigQueryService:
    def __init__(
        self,
        project_id: str = "ransa-big-data-2026",
        dataset_id: str = "ransa_gold_analytics",
    ) -> None:
        self.project_id = project_id
        self.dataset_id = dataset_id
        self._client = None

    @property
    def client(self) -> bigquery.Client:
        if self._client is None:
            self._client = bigquery.Client(project=self.project_id)
        return self._client

    def listar_rutas_recomendadas(self, limite: int = 50) -> list[dict]:
        query = f"""
            SELECT RUTA_JOIN, DISTANCIA_KM, RIESGO_PROMEDIO, RIESGO_MAXIMO,
                   COSTO_RUTA, RANKING, RECOMENDADA
            FROM `{self.project_id}.{self.dataset_id}.rutas_recomendadas`
            ORDER BY RANKING ASC
            LIMIT @limite
        """
        job_config = bigquery.QueryJobConfig(
            query_parameters=[bigquery.ScalarQueryParameter("limite", "INT64", limite)]
        )
        return [dict(row) for row in self.client.query(query, job_config=job_config)]
