import argparse
import csv
import json
from pathlib import Path


GCS_LOGISTIC_METRICS = (
    "gs://ransa-big-data-2026-lake/"
    "gold/model_metrics/logistic_regression_test_2026/"
)
GCS_DECISION_TREE_METRICS = (
    "gs://ransa-big-data-2026-lake/"
    "gold/model_metrics/decision_tree_test_2026/"
)
GCS_GBT_METRICS = (
    "gs://ransa-big-data-2026-lake/"
    "models/kiara/metrics_report/"
)
GCS_COMPARISON_OUT = (
    "gs://ransa-big-data-2026-lake/"
    "gold/model_metrics/model_comparison_2026/"
)

REPO_ROOT = Path(__file__).resolve().parents[2]
EVIDENCE_DIR = REPO_ROOT / "evidence" / "modeling"


def _cargar_json_local(ruta: Path) -> dict | None:
    if not ruta.exists():
        return None
    with ruta.open("r", encoding="utf-8") as f:
        return json.load(f)


def _extraer_desde_json_estandar(data: dict, nombre_modelo: str) -> dict | None:
    if not data:
        return None
    tm = data.get("test_metrics") or {}
    if tm.get("pr_auc") is None:
        return None
    cm = tm.get("confusion_matrix") or {}
    return {
        "model": nombre_modelo,
        "owner": data.get("owner", ""),
        "PR_AUC": float(tm["pr_auc"]),
        "ROC_AUC": float(tm["roc_auc"]),
        "Precision": float(tm["precision"]),
        "Recall": float(tm["recall"]),
        "F1": float(tm["f1"]),
        "Accuracy": float(tm["accuracy"]),
        "TP": int(cm.get("tp", 0)),
        "FP": int(cm.get("fp", 0)),
        "FN": int(cm.get("fn", 0)),
        "TN": int(cm.get("tn", 0)),
        "status": "EVALUADO_TEST",
    }


def _cargar_rf_csv_local(ruta: Path) -> dict | None:
    if not ruta.exists():
        return None
    with ruta.open("r", encoding="utf-8", newline="") as f:
        reader = csv.DictReader(f)
        row = next(reader, None)
        if not row:
            return None
        return {
            "model": "RandomForest",
            "owner": "lorena",
            "PR_AUC": float(row["PR_AUC"]),
            "ROC_AUC": float(row["ROC_AUC"]),
            "Precision": float(row["Precision"]),
            "Recall": float(row["Recall"]),
            "F1": float(row["F1"]),
            "Accuracy": float(row["Accuracy"]),
            "TP": int(row["TP"]),
            "FP": int(row["FP"]),
            "FN": int(row["FN"]),
            "TN": int(row["TN"]),
            "status": "EVALUADO_TEST",
        }


def _leer_parquet_gcs_modelo(spark, gcs_path: str, filtro_modelo: str, nombre_salida: str, owner: str) -> dict | None:
    try:
        from pyspark.sql import functions as F
        df = spark.read.parquet(gcs_path)
        fila = df.filter(F.col("MODELO") == filtro_modelo).collect()
        if not fila:
            return None
        r = fila[0].asDict()
        return {
            "model": nombre_salida,
            "owner": owner,
            "PR_AUC": float(r["PR_AUC"]),
            "ROC_AUC": float(r["ROC_AUC"]),
            "Precision": float(r["PRECISION"]),
            "Recall": float(r["RECALL"]),
            "F1": float(r["F1"]),
            "Accuracy": float(r["ACCURACY"]),
            "TP": int(r["TP"]),
            "FP": int(r["FP"]),
            "FN": int(r["FN"]),
            "TN": int(r["TN"]),
            "status": "EVALUADO_TEST",
        }
    except Exception as exc:
        print(f"[WARN] No se pudo leer {gcs_path} desde GCS: {exc}")
        return None


def main():
    parser = argparse.ArgumentParser(
        description="Compara los 4 modelos en TEST y selecciona el ganador por PR-AUC."
    )
    parser.add_argument(
        "--local-only",
        action="store_true",
        help="Usa únicamente los archivos locales en evidence/modeling/ sin iniciar Spark.",
    )
    parser.add_argument(
        "--output-csv",
        default=str(EVIDENCE_DIR / "model_comparison.csv"),
        help="Ruta local de salida para model_comparison.csv.",
    )
    parser.add_argument(
        "--gcs-output",
        default=GCS_COMPARISON_OUT,
        help="Ruta GCS opcional para escribir la comparación consolidada.",
    )
    args = parser.parse_args()

    spark = None
    if not args.local_only:
        try:
            from pyspark.sql import SparkSession
            spark = (
                SparkSession.builder
                .appName("40_compare_models_2026")
                .getOrCreate()
            )
            spark.sparkContext.setLogLevel("WARN")
        except Exception as exc:
            print(f"[WARN] Spark no disponible; usando modo local ({exc}).")

    registros = []

    # 1. Logistic Regression (local o GCS)
    lr_json_path = EVIDENCE_DIR / "logistic_regression" / "metrics.json"
    lr_metric = _extraer_desde_json_estandar(
        _cargar_json_local(lr_json_path),
        "LogisticRegression",
    )
    if lr_metric is None and spark is not None:
        lr_metric = _leer_parquet_gcs_modelo(
            spark,
            GCS_LOGISTIC_METRICS,
            "LOGISTIC_REGRESSION",
            "LogisticRegression",
            "maryory",
        )
        if lr_metric is not None and lr_json_path.parent.exists():
            lr_payload = _cargar_json_local(lr_json_path) or {}
            lr_payload["status"] = "OK"
            lr_payload["test_metrics"] = {
                "pr_auc": lr_metric["PR_AUC"],
                "roc_auc": lr_metric["ROC_AUC"],
                "precision": lr_metric["Precision"],
                "recall": lr_metric["Recall"],
                "f1": lr_metric["F1"],
                "accuracy": lr_metric["Accuracy"],
                "confusion_matrix": {
                    "tp": lr_metric["TP"],
                    "fp": lr_metric["FP"],
                    "fn": lr_metric["FN"],
                    "tn": lr_metric["TN"],
                },
            }
            with lr_json_path.open("w", encoding="utf-8") as f:
                json.dump(lr_payload, f, indent=2)

    if lr_metric is not None:
        registros.append(lr_metric)
    else:
        registros.append({
            "model": "LogisticRegression",
            "owner": "maryory",
            "PR_AUC": None,
            "ROC_AUC": None,
            "Precision": None,
            "Recall": None,
            "F1": None,
            "Accuracy": None,
            "TP": None,
            "FP": None,
            "FN": None,
            "TN": None,
            "status": "PENDIENTE_SINCRONIZAR_GCS",
        })

    # 2. Random Forest
    rf_metric = _cargar_rf_csv_local(
        EVIDENCE_DIR / "random_forest" / "test_metrics.csv"
    )
    if rf_metric is not None:
        registros.append(rf_metric)

    # 3. GBT
    gbt_metric = _extraer_desde_json_estandar(
        _cargar_json_local(EVIDENCE_DIR / "gbt" / "gbt_metrics_report.json"),
        "GBTClassifier",
    )
    if gbt_metric is not None:
        registros.append(gbt_metric)

    # 4. Decision Tree
    dt_metric = _extraer_desde_json_estandar(
        _cargar_json_local(EVIDENCE_DIR / "decision_tree" / "metrics.json"),
        "DecisionTree",
    )
    if dt_metric is None and spark is not None:
        dt_metric = _leer_parquet_gcs_modelo(
            spark,
            GCS_DECISION_TREE_METRICS,
            "DECISION_TREE",
            "DecisionTree",
            "alvaro",
        )
    if dt_metric is not None:
        registros.append(dt_metric)

    evaluados = [r for r in registros if r["PR_AUC"] is not None]
    pendientes = [r for r in registros if r["PR_AUC"] is None]
    evaluados.sort(key=lambda x: x["PR_AUC"], reverse=True)
    ordenados = evaluados + pendientes

    columnas = [
        "model",
        "owner",
        "PR_AUC",
        "ROC_AUC",
        "Precision",
        "Recall",
        "F1",
        "Accuracy",
        "TP",
        "FP",
        "FN",
        "TN",
        "status",
    ]

    out_path = Path(args.output_csv)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    with out_path.open("w", encoding="utf-8", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=columnas)
        writer.writeheader()
        for r in ordenados:
            writer.writerow({k: ("" if r[k] is None else r[k]) for k in columnas})

    print("\n==========================================================================================")
    print("COMPARACION FINAL DE MODELOS EN TEST (CRITERIO PRINCIPAL: PR-AUC)")
    print("==========================================================================================")
    for idx, r in enumerate(ordenados, start=1):
        if r["PR_AUC"] is not None:
            print(
                f"{idx}. {r['model']:<20} | PR-AUC={r['PR_AUC']:.4f} | "
                f"ROC-AUC={r['ROC_AUC']:.4f} | F1={r['F1']:.4f} | "
                f"Recall={r['Recall']:.4f} | Precision={r['Precision']:.4f}"
            )
        else:
            print(f"{idx}. {r['model']:<20} | {r['status']}")
    print("==========================================================================================")

    if evaluados:
        ganador = evaluados[0]
        sufijo = " (provisional hasta sincronizar pendientes)" if pendientes else " (DEFINITIVO)"
        print(
            f"MODELO GANADOR{sufijo}: {ganador['model']} "
            f"(PR-AUC = {ganador['PR_AUC']:.4f})"
        )

    if spark is not None and evaluados:
        try:
            df_spark = spark.createDataFrame([
                (
                    r["model"],
                    r["owner"],
                    float(r["PR_AUC"]) if r["PR_AUC"] is not None else None,
                    float(r["ROC_AUC"]) if r["ROC_AUC"] is not None else None,
                    float(r["Precision"]) if r["Precision"] is not None else None,
                    float(r["Recall"]) if r["Recall"] is not None else None,
                    float(r["F1"]) if r["F1"] is not None else None,
                    float(r["Accuracy"]) if r["Accuracy"] is not None else None,
                    int(r["TP"]) if r["TP"] is not None else None,
                    int(r["FP"]) if r["FP"] is not None else None,
                    int(r["FN"]) if r["FN"] is not None else None,
                    int(r["TN"]) if r["TN"] is not None else None,
                    r["status"],
                )
                for r in ordenados
            ], schema=(
                "model string, owner string, PR_AUC double, ROC_AUC double, "
                "Precision double, Recall double, F1 double, Accuracy double, "
                "TP int, FP int, FN int, TN int, status string"
            ))
            (
                df_spark.coalesce(1)
                .write.mode("overwrite")
                .option("header", "true")
                .csv(args.gcs_output)
            )
            print("COMPARACION GUARDADA EN GCS:", args.gcs_output)
        except Exception as exc:
            print(f"[WARN] Omitiendo escritura en GCS: {exc}")
        finally:
            spark.stop()


if __name__ == "__main__":
    main()
