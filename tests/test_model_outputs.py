import csv
import json
from pathlib import Path
import unittest


REPO_ROOT = Path(__file__).resolve().parents[1]
EVIDENCE_MODELING = REPO_ROOT / "evidence" / "modeling"


class TestModelOutputs(unittest.TestCase):
    def test_model_comparison_csv_schema_and_ranges(self):
        comp_path = EVIDENCE_MODELING / "model_comparison.csv"
        self.assertTrue(comp_path.exists(), "Debe existir evidence/modeling/model_comparison.csv")

        with comp_path.open("r", encoding="utf-8", newline="") as f:
            reader = csv.DictReader(f)
            rows = list(reader)

        expected_cols = {
            "model", "owner", "PR_AUC", "ROC_AUC", "Precision",
            "Recall", "F1", "Accuracy", "TP", "FP", "FN", "TN", "status"
        }
        self.assertTrue(expected_cols.issubset(set(reader.fieldnames or [])))
        self.assertEqual(len(rows), 4, "Deben figurar los 4 modelos del proyecto")

        evaluados = [r for r in rows if r["status"] == "EVALUADO_TEST"]
        self.assertGreaterEqual(len(evaluados), 3)

        pr_aucs = [float(r["PR_AUC"]) for r in evaluados]
        self.assertEqual(pr_aucs, sorted(pr_aucs, reverse=True))

        for r in evaluados:
            for metrica in ("PR_AUC", "ROC_AUC", "Precision", "Recall", "F1", "Accuracy"):
                val = float(r[metrica])
                self.assertGreaterEqual(val, 0.0)
                self.assertLessEqual(val, 1.0)
            total_cm = int(r["TP"]) + int(r["FP"]) + int(r["FN"]) + int(r["TN"])
            self.assertEqual(total_cm, 1431)

    def test_json_reports_consistency(self):
        for rel in ("decision_tree/metrics.json", "gbt/gbt_metrics_report.json"):
            ruta = EVIDENCE_MODELING / rel
            self.assertTrue(ruta.exists(), f"Falta archivo de métricas: {rel}")
            with ruta.open("r", encoding="utf-8") as f:
                payload = json.load(f)
            cm = payload["test_metrics"]["confusion_matrix"]
            self.assertEqual(cm["tp"] + cm["fp"] + cm["fn"] + cm["tn"], 1431)


if __name__ == "__main__":
    unittest.main()
