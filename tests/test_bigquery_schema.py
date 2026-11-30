import importlib.util
from pathlib import Path
import unittest
import yaml


REPO_ROOT = Path(__file__).resolve().parents[1]
VAL_PATH = REPO_ROOT / "src" / "bigquery" / "46_validate_bigquery_load.py"

spec = importlib.util.spec_from_file_location("validate_bq_46", VAL_PATH)
val_mod = importlib.util.module_from_spec(spec)
spec.loader.exec_module(val_mod)


class TestBigQuerySchema(unittest.TestCase):
    def test_bigquery_expected_schemas_match_config(self):
        cfg_path = REPO_ROOT / "config" / "project_config.yaml"
        with cfg_path.open("r", encoding="utf-8") as f:
            cfg = yaml.safe_load(f)

        bq_cfg = cfg["bigquery"]
        self.assertEqual(bq_cfg["location"], "southamerica-west1")

        bq_tables = bq_cfg["tables"]
        self.assertIn(bq_tables["fact_segment_risk"], val_mod.EXPECTED)
        self.assertIn(bq_tables["route_recommendations"], val_mod.EXPECTED)
        self.assertIn("RISK_SCORE", val_mod.EXPECTED["hecho_riesgo_tramo"]["columns"])
        self.assertIn(
            "WEIGHTED_RISK_SCORE",
            val_mod.EXPECTED["rutas_recomendadas"]["columns"],
        )


if __name__ == "__main__":
    unittest.main()
