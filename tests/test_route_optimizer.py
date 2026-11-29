import importlib.util
from pathlib import Path
import unittest


REPO_ROOT = Path(__file__).resolve().parents[1]
MOD_PATH = REPO_ROOT / "src" / "optimization" / "43_optimize_routes.py"

spec = importlib.util.spec_from_file_location("optimize_routes_43", MOD_PATH)
opt_mod = importlib.util.module_from_spec(spec)
spec.loader.exec_module(opt_mod)


class TestRouteOptimizer(unittest.TestCase):
    def test_calcular_costo_compuesto_valido(self):
        costo = opt_mod.calcular_costo_compuesto(0.2, 0.8, alpha=0.45, beta=0.55)
        self.assertAlmostEqual(costo, 0.45 * 0.2 + 0.55 * 0.8, places=6)

    def test_pesos_invalidos_lanzan_error(self):
        with self.assertRaises(ValueError):
            opt_mod.calcular_costo_compuesto(0.5, 0.5, alpha=0.7, beta=0.5)

    def test_optimizar_candidatas_prioriza_menor_costo(self):
        candidatas = [
            {"RUTA_JOIN": "PE-1N", "DISTANCIA_KM": 120.0, "RIESGO_PROMEDIO": 0.70},
            {"RUTA_JOIN": "PE-22", "DISTANCIA_KM": 135.0, "RIESGO_PROMEDIO": 0.20},
            {"RUTA_JOIN": "PE-3S", "DISTANCIA_KM": 200.0, "RIESGO_PROMEDIO": 0.50},
        ]
        resultado = opt_mod.optimizar_candidatas(candidatas, alpha=0.45, beta=0.55)
        self.assertEqual(len(resultado), 3)
        self.assertEqual(resultado[0]["RANKING"], 1)
        self.assertTrue(resultado[0]["RECOMENDADA"])
        self.assertEqual(resultado[0]["RUTA_JOIN"], "PE-22")


if __name__ == "__main__":
    unittest.main()
