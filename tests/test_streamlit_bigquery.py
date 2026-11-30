from pathlib import Path
import sys
import unittest
from unittest.mock import MagicMock, patch
import yaml


REPO_ROOT = Path(__file__).resolve().parents[1]
APP_DIR = REPO_ROOT / "app"
if str(APP_DIR) not in sys.path:
    sys.path.insert(0, str(APP_DIR))

from services import bigquery_service  # noqa: E402
from services.bigquery_service import BigQueryService, BigQueryServiceError  # noqa: E402
from services.route_service import ponderar_alternativas  # noqa: E402


class TestStreamlitBigQueryIntegration(unittest.TestCase):
    def test_project_config_views_and_location(self):
        cfg_path = REPO_ROOT / "config" / "project_config.yaml"
        with cfg_path.open("r", encoding="utf-8") as f:
            cfg = yaml.safe_load(f)

        bq = cfg["bigquery"]
        self.assertEqual(bq["location"], "southamerica-west1")
        views = set(bq["views"].values())
        self.assertEqual(
            views,
            {
                "vw_tramos_riesgo",
                "vw_comparacion_rutas",
                "vw_ruta_recomendada_detalle",
                "vw_resumen_corredores",
            },
        )

    def test_bigquery_service_loads_config_and_passes_location(self):
        fake_bq = MagicMock()
        mock_client = MagicMock()
        fake_bq.Client.return_value = mock_client
        mock_job = MagicMock()
        mock_job.result.return_value = [
            {
                "SCENARIO": "BALANCED_OPTIMAL",
                "TOTAL_DISTANCE_KM": 512.4,
                "TOTAL_RISK_EXPOSURE": 18.2,
                "WEIGHTED_RISK_SCORE": 0.2145,
                "N_SEGMENTS": 42,
                "DISTANCE_INCREASE_PCT": 3.5,
                "EXPOSURE_REDUCTION_PCT": 28.4,
                "IS_RECOMMENDED": 1,
            }
        ]
        mock_client.query.return_value = mock_job

        with patch.object(bigquery_service, "bigquery", fake_bq):
            svc = BigQueryService()
            self.assertEqual(svc.project_id, "ransa-big-data-2026")
            self.assertEqual(svc.dataset_id, "ransa_gold_analytics")
            self.assertEqual(svc.location, "southamerica-west1")

            filas = svc.listar_comparacion_rutas(limite=10)
            self.assertEqual(len(filas), 1)

            fake_bq.Client.assert_called_once_with(
                project="ransa-big-data-2026",
                location="southamerica-west1",
            )
            args_q, kwargs_q = mock_client.query.call_args
            sql_enviado = args_q[0]
            self.assertEqual(kwargs_q["location"], "southamerica-west1")
            self.assertIn("vw_comparacion_rutas", sql_enviado)
            for col in (
                "SCENARIO",
                "TOTAL_DISTANCE_KM",
                "TOTAL_RISK_EXPOSURE",
                "WEIGHTED_RISK_SCORE",
                "N_SEGMENTS",
                "DISTANCE_INCREASE_PCT",
                "EXPOSURE_REDUCTION_PCT",
                "IS_RECOMMENDED",
            ):
                self.assertIn(col, sql_enviado)

    def test_bigquery_service_wraps_query_errors(self):
        fake_bq = MagicMock()
        mock_client = MagicMock()
        mock_client.query.side_effect = RuntimeError("timeout simulado")
        fake_bq.Client.return_value = mock_client

        with patch.object(bigquery_service, "bigquery", fake_bq):
            svc = BigQueryService()
            with self.assertRaises(BigQueryServiceError):
                svc.listar_comparacion_rutas()

    def test_route_service_supports_both_schemas_and_none_values(self):
        # 1. Esquema real BigQuery (vw_comparacion_rutas) con valores None protegidos
        escenarios_bq = [
            {
                "SCENARIO": "SHORTEST_PATH",
                "TOTAL_DISTANCE_KM": 500.0,
                "WEIGHTED_RISK_SCORE": 0.65,
                "DISTANCE_INCREASE_PCT": None,
            },
            {
                "SCENARIO": "RISK_AWARE",
                "TOTAL_DISTANCE_KM": 520.0,
                "WEIGHTED_RISK_SCORE": 0.20,
                "DISTANCE_INCREASE_PCT": 4.0,
            },
            {
                "SCENARIO": "INCOMPLETE_ROW",
                "TOTAL_DISTANCE_KM": None,
                "WEIGHTED_RISK_SCORE": None,
            },
        ]
        res_bq = ponderar_alternativas(escenarios_bq, alpha_distancia=0.45)
        self.assertEqual(len(res_bq), 3)
        self.assertEqual(res_bq[0]["RANKING_DINAMICO"], 1)
        self.assertTrue(res_bq[0]["RECOMENDADA"])

        # 2. Esquema legacy (DISTANCIA_KM / RIESGO_PROMEDIO)
        legacy = [
            {"RUTA_JOIN": "PE-1N", "DISTANCIA_KM": 120.0, "RIESGO_PROMEDIO": 0.70},
            {"RUTA_JOIN": "PE-22", "DISTANCIA_KM": 135.0, "RIESGO_PROMEDIO": 0.20},
        ]
        res_leg = ponderar_alternativas(legacy, alpha_distancia=0.45)
        self.assertEqual(res_leg[0]["RUTA_JOIN"], "PE-22")
        self.assertTrue(res_leg[0]["RECOMENDADA"])


if __name__ == "__main__":
    unittest.main()
