from pathlib import Path
import sys
import unittest


REPO_ROOT = Path(__file__).resolve().parents[1]
APP_DIR = REPO_ROOT / "app"
if str(APP_DIR) not in sys.path:
    sys.path.insert(0, str(APP_DIR))

from services.route_service import ponderar_alternativas  # noqa: E402


class TestRouteOptimizer(unittest.TestCase):
    def test_pesos_invalidos_lanzan_error(self):
        with self.assertRaises(ValueError):
            ponderar_alternativas(
                [{"RUTA_JOIN": "PE-1N", "DISTANCIA_KM": 120.0, "RIESGO_PROMEDIO": 0.70}],
                alpha_distancia=1.2,
            )

    def test_optimizar_candidatas_prioriza_menor_costo_legacy(self):
        candidatas = [
            {"RUTA_JOIN": "PE-1N", "DISTANCIA_KM": 120.0, "RIESGO_PROMEDIO": 0.70},
            {"RUTA_JOIN": "PE-22", "DISTANCIA_KM": 135.0, "RIESGO_PROMEDIO": 0.20},
            {"RUTA_JOIN": "PE-3S", "DISTANCIA_KM": 200.0, "RIESGO_PROMEDIO": 0.50},
        ]
        resultado = ponderar_alternativas(candidatas, alpha_distancia=0.45)
        self.assertEqual(len(resultado), 3)
        self.assertEqual(resultado[0]["RANKING_DINAMICO"], 1)
        self.assertTrue(resultado[0]["RECOMENDADA"])
        self.assertEqual(resultado[0]["RUTA_JOIN"], "PE-22")

    def test_optimizar_candidatas_esquema_bigquery_y_nulos(self):
        escenarios = [
            {
                "SCENARIO": "SHORTEST",
                "TOTAL_DISTANCE_KM": 480.0,
                "WEIGHTED_RISK_SCORE": 0.62,
            },
            {
                "SCENARIO": "BALANCED",
                "TOTAL_DISTANCE_KM": 495.0,
                "WEIGHTED_RISK_SCORE": 0.21,
            },
            {
                "SCENARIO": "RISK_PRIORITY",
                "TOTAL_DISTANCE_KM": 560.0,
                "WEIGHTED_RISK_SCORE": None,
            },
        ]
        resultado = ponderar_alternativas(escenarios, alpha_distancia=0.45)
        self.assertEqual(len(resultado), 3)
        self.assertEqual(resultado[0]["RANKING_DINAMICO"], 1)
        self.assertTrue(resultado[0]["RECOMENDADA"])


if __name__ == "__main__":
    unittest.main()
