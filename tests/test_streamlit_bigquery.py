from pathlib import Path
import sys
import unittest
from unittest.mock import MagicMock, patch
import yaml


REPO_ROOT = Path(__file__).resolve().parents[1]
APP_DIR = REPO_ROOT / "app"
if str(APP_DIR) not in sys.path:
    sys.path.insert(0, str(APP_DIR))

from components.map_utils import (  # noqa: E402
    construir_mapa_comparacion_rutas,
    construir_mapa_detalle_tramo,
    construir_mapa_red_riesgo,
    convertir_tramos_a_listas_plotly,
)
from components.ui_theme import compact_html  # noqa: E402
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
        for expected_view in (
            "vw_tramos_riesgo",
            "vw_comparacion_rutas",
            "vw_ruta_recomendada_detalle",
            "vw_resumen_corredores",
        ):
            self.assertIn(expected_view, views)

    def test_bigquery_service_all_methods_and_cache(self):
        fake_bq = MagicMock()
        mock_client = MagicMock()
        fake_bq.Client.return_value = mock_client

        def side_effect_query(sql, job_config=None, location=None):
            self.assertEqual(location, "southamerica-west1")
            job = MagicMock()
            if "COUNT(*) AS total_tramos" in sql:
                job.result.return_value = [
                    {
                        "total_tramos": 7058,
                        "total_rutas": 160,
                        "total_departamentos": 24,
                        "risk_score_promedio": 0.3697,
                        "risk_score_maximo": 0.9412,
                        "tramos_prediccion_afectacion": 1653,
                    }
                ]
            elif "vw_comparacion_rutas" in sql:
                job.result.return_value = [
                    {
                        "SCENARIO": "BALANCED",
                        "ORIGIN_NODE": "-14.29199,-71.21986",
                        "DESTINATION_NODE": "-15.14159,-74.98068",
                        "TOTAL_DISTANCE_KM": 886.85,
                        "TOTAL_RISK_EXPOSURE": 354.55,
                        "WEIGHTED_RISK_SCORE": 0.3998,
                        "N_SEGMENTS": 269,
                        "DISTANCE_INCREASE_PCT": 5.39,
                        "EXPOSURE_REDUCTION_PCT": 35.99,
                        "IS_RECOMMENDED": 1,
                    }
                ]
            elif "vw_resumen_corredores" in sql:
                job.result.return_value = [
                    {
                        "RUTA_JOIN": "PE30A",
                        "TOTAL_TRAMOS": 48,
                        "DISTANCIA_TOTAL_KM": 412.5,
                        "RISK_SCORE_PROMEDIO": 0.7861,
                        "RISK_SCORE_MAXIMO": 0.92,
                        "TRAMOS_PREDICCION_AFECTACION": 39,
                        "PCT_TRAMOS_PREDICCION_AFECTACION": 81.25,
                    }
                ]
            elif "rutas_recomendadas_detalle" in sql:
                job.result.return_value = [
                    {
                        "SCENARIO": "BALANCED",
                        "SEQUENCE": 1,
                        "ID_TRAMO": 1001,
                        "NODE_FROM": "-14.29199,-71.21986",
                        "NODE_TO": "-14.35000,-71.40000",
                        "RUTA_JOIN": "PE30A",
                        "DEPARTAMENTO": "CUSCO",
                        "LONGITUD_KM": 12.4,
                        "RISK_SCORE": 0.31,
                        "RISK_EXPOSURE": 3.84,
                        "GEOMETRIA_WKT": "LINESTRING (-71.21986 -14.29199, -71.40000 -14.35000)",
                    }
                ]
            elif "CAST(ID_TRAMO AS STRING)" in sql:
                job.result.return_value = [
                    {
                        "ID_TRAMO": 1001,
                        "RUTA_JOIN": "PE3S",
                        "CODIGO_RUTA": "PE-3S",
                        "RUTA_NORMALIZADA": "PE-3S",
                        "DEPARTAMENTO": "CUSCO",
                        "LONGITUD_KM": 8.42,
                        "RISK_SCORE": 0.7420,
                        "MODEL_PREDICTION": 1,
                        "MODEL_NAME": "RandomForest",
                        "LAT_INICIO": -13.52,
                        "LON_INICIO": -71.97,
                        "LAT_FIN": -13.58,
                        "LON_FIN": -71.91,
                        "GEOMETRIA_WKT": "LINESTRING (-71.97 -13.52, -71.91 -13.58)",
                    }
                ]
            else:
                job.result.return_value = [
                    {
                        "ID_TRAMO": 1001,
                        "RUTA_JOIN": "PE3S",
                        "CODIGO_RUTA": "PE-3S",
                        "RUTA_NORMALIZADA": "PE-3S",
                        "DEPARTAMENTO": "CUSCO",
                        "LONGITUD_KM": 8.42,
                        "RISK_SCORE": 0.7420,
                        "MODEL_PREDICTION": 1,
                        "MODEL_NAME": "RandomForest",
                        "LAT_INICIO": -13.52,
                        "LON_INICIO": -71.97,
                        "LAT_FIN": -13.58,
                        "LON_FIN": -71.91,
                        "GEOMETRIA_WKT": "LINESTRING (-71.97 -13.52, -71.91 -13.58)",
                    }
                ]
            return job

        mock_client.query.side_effect = side_effect_query

        with patch.object(bigquery_service, "bigquery", fake_bq):
            svc = BigQueryService()
            resumen1 = svc.obtener_resumen_red()
            resumen2 = svc.obtener_resumen_red()  # hit de caché
            self.assertEqual(resumen1["total_tramos"], 7058)
            self.assertEqual(resumen1, resumen2)
            self.assertEqual(mock_client.query.call_count, 1)

            rutas = svc.listar_rutas_recomendadas()
            self.assertEqual(rutas[0]["SCENARIO"], "BALANCED")

            tramos = svc.listar_tramos_mapa(
                ruta="PE3S", departamento="CUSCO", nivel_riesgo="ALTO", prediccion=1
            )
            self.assertEqual(len(tramos), 1)
            sql_mapa = mock_client.query.call_args[0][0]
            self.assertIn("ST_SIMPLIFY(SAFE.ST_GEOGFROMTEXT(GEOMETRIA_WKT), 2500)", sql_mapa)

            detalle = svc.obtener_detalle_ruta_recomendada()
            self.assertEqual(detalle[0]["SCENARIO"], "BALANCED")
            sql_detalle = mock_client.query.call_args[0][0]
            self.assertIn("ST_SIMPLIFY(SAFE.ST_GEOGFROMTEXT(GEOMETRIA_WKT), 500)", sql_detalle)

            corredores = svc.listar_corredores_riesgo(limite=5)
            self.assertEqual(corredores[0]["RUTA_JOIN"], "PE30A")

            tramo_id = svc.obtener_tramo_por_id(1001)
            self.assertIsNotNone(tramo_id)
            self.assertEqual(tramo_id["CODIGO_RUTA"], "PE-3S")
            sql_tramo = mock_client.query.call_args[0][0]
            self.assertNotIn("ST_SIMPLIFY", sql_tramo)

            svc.limpiar_cache()
            self.assertEqual(len(svc._cache), 0)

    def test_bigquery_service_wraps_query_errors(self):
        fake_bq = MagicMock()
        mock_client = MagicMock()
        mock_client.query.side_effect = RuntimeError("timeout simulado")
        fake_bq.Client.return_value = mock_client

        with patch.object(bigquery_service, "bigquery", fake_bq):
            svc = BigQueryService()
            with self.assertRaises(BigQueryServiceError):
                svc.listar_rutas_recomendadas()

    def test_wkt_conversion_and_plotly_maps_marker_sizes(self):
        muestra = [
            {
                "ID_TRAMO": 10,
                "CODIGO_RUTA": "PE-1N",
                "DEPARTAMENTO": "LIMA",
                "LONGITUD_KM": 15.2,
                "RISK_SCORE": 0.22,
                "MODEL_PREDICTION": 0,
                "GEOMETRIA_WKT": "LINESTRING (-77.03 -12.04, -77.10 -11.95)",
            },
            {
                "ID_TRAMO": 20,
                "CODIGO_RUTA": "PE-3S",
                "DEPARTAMENTO": "CUSCO",
                "LONGITUD_KM": 9.8,
                "RISK_SCORE": 0.78,
                "MODEL_PREDICTION": 1,
                "GEOMETRIA_WKT": "MULTILINESTRING ((-71.97 -13.52, -71.95 -13.55), (-71.95 -13.55, -71.90 -13.60))",
            },
        ]
        lats, lons, hovers = convertir_tramos_a_listas_plotly(muestra)
        self.assertIn(None, lats)
        self.assertEqual(len(lats), len(lons))
        self.assertEqual(len(lats), len(hovers))

        fig_red = construir_mapa_red_riesgo(muestra)
        self.assertGreaterEqual(len(fig_red.data), 2)

        fig_det = construir_mapa_detalle_tramo(muestra[1])
        marker_traces = [t for t in fig_det.data if t.mode == "markers"]
        self.assertEqual(len(marker_traces), 1)
        self.assertEqual(marker_traces[0].marker.size, 10)

        seg_rutas = [
            {
                "SCENARIO": "SHORTEST",
                "SEQUENCE": 1,
                "ID_TRAMO": 1,
                "RUTA_JOIN": "PE-1S",
                "GEOMETRIA_WKT": "LINESTRING (-76.0 -13.5, -75.0 -14.5)",
            },
            {
                "SCENARIO": "BALANCED",
                "SEQUENCE": 1,
                "ID_TRAMO": 2,
                "RUTA_JOIN": "PE-30A",
                "GEOMETRIA_WKT": "LINESTRING (-76.0 -13.5, -74.8 -14.2, -75.0 -14.5)",
            },
        ]
        fig_comp = construir_mapa_comparacion_rutas(
            seg_rutas,
            origen_str="-13.5,-76.0",
            destino_str="-14.5,-75.0",
        )
        for trace in fig_comp.data:
            if trace.mode == "markers":
                self.assertEqual(trace.marker.size, 10)

    def test_no_raw_indented_html_in_app(self):
        ejemplo = """
            <div class="ransa-card">
                <span>Prueba</span>
            </div>
        """
        limpio = compact_html(ejemplo)
        for linea in limpio.splitlines():
            self.assertEqual(linea, linea.lstrip(), "Ninguna línea HTML debe tener sangría inicial")

        for py_file in APP_DIR.rglob("*.py"):
            if py_file.name == "ui_theme.py":
                tema_css = py_file.read_text(encoding="utf-8")
                self.assertIn('[data-stale="true"]', tema_css)
                self.assertIn("#D0DBD5", tema_css)
                self.assertIn("#0F1F18", tema_css)
                self.assertIn("#334B41", tema_css)
                continue
            contenido = py_file.read_text(encoding="utf-8")
            self.assertNotIn(
                "unsafe_allow_html=True",
                contenido,
                f"{py_file.name} debe usar render_html() en lugar de st.markdown crudo.",
            )

    def test_route_service_supports_both_schemas_and_none_values(self):
        escenarios_bq = [
            {"SCENARIO": "SHORTEST", "TOTAL_DISTANCE_KM": 841.53, "WEIGHTED_RISK_SCORE": 0.658},
            {"SCENARIO": "BALANCED", "TOTAL_DISTANCE_KM": 886.85, "WEIGHTED_RISK_SCORE": 0.399},
            {"SCENARIO": "INCOMPLETE", "TOTAL_DISTANCE_KM": None, "WEIGHTED_RISK_SCORE": None},
        ]
        res_bq = ponderar_alternativas(escenarios_bq, alpha_distancia=0.45)
        self.assertEqual(len(res_bq), 3)
        self.assertTrue(res_bq[0]["RECOMENDADA"])
        legacy = [
            {"RUTA_JOIN": "PE-1N", "DISTANCIA_KM": 120.0, "RIESGO_PROMEDIO": 0.70},
            {"RUTA_JOIN": "PE-22", "DISTANCIA_KM": 135.0, "RIESGO_PROMEDIO": 0.20},
        ]
        res_leg = ponderar_alternativas(legacy, alpha_distancia=0.45)
        self.assertEqual(res_leg[0]["RUTA_JOIN"], "PE-22")


if __name__ == "__main__":
    unittest.main()
