import importlib.util
from pathlib import Path
import unittest


REPO_ROOT = Path(__file__).resolve().parents[1]
VAL_PATH = REPO_ROOT / "src" / "bigquery" / "46_validate_bigquery_load.py"

spec = importlib.util.spec_from_file_location("validate_bq_46", VAL_PATH)
val_mod = importlib.util.module_from_spec(spec)
spec.loader.exec_module(val_mod)


class TestBigQuerySchema(unittest.TestCase):
    def test_bigquery_expected_schemas_match_config(self):
        cfg_path = REPO_ROOT / "config" / "project_config.yaml"
        texto = cfg_path.read_text(encoding="utf-8")
        self.assertIn('fact_segment_risk: "hecho_riesgo_tramo"', texto)
        self.assertIn('route_recommendations: "rutas_recomendadas"', texto)
        self.assertIn("SCORE_RIESGO", val_mod.EXPECTED_SCHEMAS["hecho_riesgo_tramo"])
        self.assertIn("COSTO_RUTA", val_mod.EXPECTED_SCHEMAS["rutas_recomendadas"])


if __name__ == "__main__":
    unittest.main()
