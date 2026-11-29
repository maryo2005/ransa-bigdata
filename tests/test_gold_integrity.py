import csv
from pathlib import Path
import unittest


REPO_ROOT = Path(__file__).resolve().parents[1]


class TestGoldIntegrity(unittest.TestCase):
    def test_config_gold_parameters(self):
        cfg_path = REPO_ROOT / "config" / "project_config.yaml"
        self.assertTrue(cfg_path.exists(), "Debe existir config/project_config.yaml")
        texto = cfg_path.read_text(encoding="utf-8")
        self.assertIn("total_segments: 7058", texto)
        self.assertIn("total_routes: 160", texto)
        self.assertIn("num_features: 38", texto)
        self.assertIn("fit_rows: 4501", texto)
        self.assertIn("validation_rows: 1126", texto)
        self.assertIn("train_rows: 5627", texto)
        self.assertIn("test_rows: 1431", texto)

    def test_gold_sample_integrity(self):
        csv.field_size_limit(10 * 1024 * 1024)
        sample_path = REPO_ROOT / "data" / "sample" / "gold_integrado_sample.csv"
        self.assertTrue(sample_path.exists(), "Debe existir data/sample/gold_integrado_sample.csv")

        with sample_path.open("r", encoding="utf-8", newline="") as f:
            reader = csv.DictReader(f)
            rows = list(reader)

        self.assertGreater(len(rows), 0, "La muestra Gold no debe estar vacía")
        self.assertIn("ID_TRAMO", reader.fieldnames)
        self.assertIn("AFECTACION_TRAMO", reader.fieldnames)

        ids = [r["ID_TRAMO"] for r in rows]
        self.assertTrue(all(ids), "Ningún ID_TRAMO debe ser vacío")
        self.assertEqual(len(ids), len(set(ids)), "ID_TRAMO debe ser único en la muestra")

        targets = {str(r["AFECTACION_TRAMO"]).strip() for r in rows}
        self.assertTrue(targets.issubset({"0", "1", "0.0", "1.0"}))


if __name__ == "__main__":
    unittest.main()
