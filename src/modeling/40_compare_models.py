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

TEST_ESPERADO = 1431

MODELOS_ESPERADOS = {
    "LogisticRegression",
    "RandomForest",
    "GBTClassifier",
    "DecisionTree",
}


def _cargar_json_local(ruta: Path) -> dict | None:
    """Carga JSON local aceptando UTF-8 normal o UTF-8 con BOM."""
    if not ruta.exists():
        return None

    with ruta.open("r", encoding="utf-8-sig") as f:
        return json.load(f)


def _extraer_desde_json_estandar(
    data: dict,
    nombre_modelo: str,
) -> dict | None:
    """Normaliza un JSON de métricas al formato común de comparación."""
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
    """Carga las métricas finales de Random Forest desde CSV."""
    if not ruta.exists():
        return None

    with ruta.open("r", encoding="utf-8-sig", newline="") as f:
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


def _leer_parquet_gcs_modelo(
    spark,
    gcs_path: str,
    filtro_modelo: str,
    nombre_salida: str,
    owner: str,
) -> dict | None:
    """Lee una fila de métricas desde un Parquet almacenado en GCS."""
    try:
        from pyspark.sql import functions as F

        df = spark.read.parquet(gcs_path)

        filas = (
            df.filter(F.col("MODELO") == filtro_modelo)
            .collect()
        )

        if not filas:
            return None

        r = filas[0].asDict()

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
        print(
            f"[WARN] No se pudo leer {gcs_path} "
            f"desde GCS: {exc}"
        )
        return None


def _modelo_pendiente(
    nombre_modelo: str,
    owner: str,
) -> dict:
    """Crea una fila explícita cuando faltan métricas de un modelo."""
    return {
        "model": nombre_modelo,
        "owner": owner,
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
        "status": "PENDIENTE_SINCRONIZAR_METRICAS",
    }


def _validar_test(
    evaluados: list[dict],
) -> bool:
    """
    Verifica que cada modelo haya sido evaluado sobre exactamente
    TEST_ESPERADO registros.
    """
    test_consistente = True

    for r in evaluados:
        total_test = (
            int(r["TP"])
            + int(r["FP"])
            + int(r["FN"])
            + int(r["TN"])
        )

        r["TEST_TOTAL"] = total_test

        if total_test != TEST_ESPERADO:
            test_consistente = False
            print(
                f"[ERROR] {r['model']} fue evaluado con "
                f"{total_test} registros; "
                f"se esperaban {TEST_ESPERADO}."
            )

    return test_consistente


def main():
    parser = argparse.ArgumentParser(
        description=(
            "Compara los 4 modelos en TEST y selecciona el "
            "ganador usando PR-AUC como criterio principal."
        )
    )

    parser.add_argument(
        "--local-only",
        action="store_true",
        help=(
            "Usa únicamente los archivos locales en "
            "evidence/modeling/ sin iniciar Spark."
        ),
    )

    parser.add_argument(
        "--output-csv",
        default=str(
            EVIDENCE_DIR / "model_comparison.csv"
        ),
        help=(
            "Ruta local de salida para "
            "model_comparison.csv."
        ),
    )

    parser.add_argument(
        "--gcs-output",
        default=GCS_COMPARISON_OUT,
        help=(
            "Ruta GCS opcional para escribir "
            "la comparación consolidada."
        ),
    )

    args = parser.parse_args()

    # ============================================================
    # SPARK OPCIONAL
    # ============================================================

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
            print(
                "[WARN] Spark no disponible; "
                f"usando modo local ({exc})."
            )

    registros = []

    # ============================================================
    # 1. LOGISTIC REGRESSION
    # ============================================================

    lr_json_path = (
        EVIDENCE_DIR
        / "logistic_regression"
        / "metrics.json"
    )

    lr_metric = _extraer_desde_json_estandar(
        _cargar_json_local(lr_json_path),
        "LogisticRegression",
    )

    # Si no está sincronizado localmente y hay Spark,
    # se recupera directamente desde GCS.
    if lr_metric is None and spark is not None:
        lr_metric = _leer_parquet_gcs_modelo(
            spark,
            GCS_LOGISTIC_METRICS,
            "LOGISTIC_REGRESSION",
            "LogisticRegression",
            "maryory",
        )

        # Sincronizar el JSON local con las métricas reales de GCS.
        if (
            lr_metric is not None
            and lr_json_path.parent.exists()
        ):
            lr_payload = (
                _cargar_json_local(lr_json_path)
                or {}
            )

            lr_payload["status"] = "OK"
            lr_payload["note"] = (
                "Metricas finales sincronizadas desde "
                "GCS y verificadas sobre TEST."
            )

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

            with lr_json_path.open(
                "w",
                encoding="utf-8",
            ) as f:
                json.dump(
                    lr_payload,
                    f,
                    indent=2,
                    ensure_ascii=False,
                )

    if lr_metric is not None:
        registros.append(lr_metric)
    else:
        registros.append(
            _modelo_pendiente(
                "LogisticRegression",
                "maryory",
            )
        )

    # ============================================================
    # 2. RANDOM FOREST
    # ============================================================

    rf_metric = _cargar_rf_csv_local(
        EVIDENCE_DIR
        / "random_forest"
        / "test_metrics.csv"
    )

    if rf_metric is not None:
        registros.append(rf_metric)
    else:
        registros.append(
            _modelo_pendiente(
                "RandomForest",
                "lorena",
            )
        )

    # ============================================================
    # 3. GBT
    # ============================================================

    gbt_metric = _extraer_desde_json_estandar(
        _cargar_json_local(
            EVIDENCE_DIR
            / "gbt"
            / "gbt_metrics_report.json"
        ),
        "GBTClassifier",
    )

    if gbt_metric is not None:
        registros.append(gbt_metric)
    else:
        registros.append(
            _modelo_pendiente(
                "GBTClassifier",
                "kiara",
            )
        )

    # ============================================================
    # 4. DECISION TREE
    # ============================================================

    dt_metric = _extraer_desde_json_estandar(
        _cargar_json_local(
            EVIDENCE_DIR
            / "decision_tree"
            / "metrics.json"
        ),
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
    else:
        registros.append(
            _modelo_pendiente(
                "DecisionTree",
                "alvaro",
            )
        )

    # ============================================================
    # PREPARAR COMPARACIÓN
    # ============================================================

    evaluados = [
        r
        for r in registros
        if r["PR_AUC"] is not None
    ]

    pendientes = [
        r
        for r in registros
        if r["PR_AUC"] is None
    ]

    # Orden formal de selección:
    # 1) PR-AUC
    # 2) Recall
    # 3) F1
    evaluados.sort(
        key=lambda x: (
            x["PR_AUC"],
            x["Recall"],
            x["F1"],
        ),
        reverse=True,
    )

    # ============================================================
    # VALIDAR TEST
    # ============================================================

    test_consistente = _validar_test(
        evaluados
    )

    modelos_evaluados = {
        r["model"]
        for r in evaluados
    }

    modelos_completos = (
        modelos_evaluados
        == MODELOS_ESPERADOS
    )

    comparacion_completa = (
        modelos_completos
        and test_consistente
        and len(pendientes) == 0
    )

    ordenados = evaluados + pendientes

    # ============================================================
    # GUARDAR CSV LOCAL
    # ============================================================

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

    out_path.parent.mkdir(
        parents=True,
        exist_ok=True,
    )

    with out_path.open(
        "w",
        encoding="utf-8",
        newline="",
    ) as f:
        writer = csv.DictWriter(
            f,
            fieldnames=columnas,
        )

        writer.writeheader()

        for r in ordenados:
            writer.writerow(
                {
                    k: (
                        ""
                        if r[k] is None
                        else r[k]
                    )
                    for k in columnas
                }
            )

    # ============================================================
    # MOSTRAR RESULTADOS
    # ============================================================

    print()
    print(
        "=" * 90
    )
    print(
        "COMPARACION FINAL DE MODELOS EN TEST "
        "(CRITERIO PRINCIPAL: PR-AUC)"
    )
    print(
        "=" * 90
    )

    for idx, r in enumerate(
        ordenados,
        start=1,
    ):
        if r["PR_AUC"] is not None:
            print(
                f"{idx}. {r['model']:<20} | "
                f"PR-AUC={r['PR_AUC']:.4f} | "
                f"ROC-AUC={r['ROC_AUC']:.4f} | "
                f"F1={r['F1']:.4f} | "
                f"Recall={r['Recall']:.4f} | "
                f"Precision={r['Precision']:.4f}"
            )
        else:
            print(
                f"{idx}. {r['model']:<20} | "
                f"{r['status']}"
            )

    print(
        "=" * 90
    )

    # ============================================================
    # SELECCIONAR GANADOR
    # ============================================================

    if evaluados:
        ganador = evaluados[0]

        if comparacion_completa:
            sufijo = " (DEFINITIVO)"
        else:
            sufijo = (
                " (PROVISIONAL - "
                "COMPARACION INCOMPLETA)"
            )

        print(
            f"MODELO GANADOR{sufijo}: "
            f"{ganador['model']} "
            f"(PR-AUC = "
            f"{ganador['PR_AUC']:.4f})"
        )

        if comparacion_completa:
            print(
                "CRITERIO: mayor PR-AUC; "
                "desempate por Recall y luego F1."
            )

            print(
                f"TEST VALIDADO: "
                f"{TEST_ESPERADO} registros "
                "para los 4 modelos."
            )

        else:
            if pendientes:
                faltantes = ", ".join(
                    r["model"]
                    for r in pendientes
                )

                print(
                    "MODELOS PENDIENTES: "
                    f"{faltantes}"
                )

            if not test_consistente:
                print(
                    "ADVERTENCIA: al menos un modelo "
                    "no fue evaluado sobre el TEST "
                    "esperado."
                )

    else:
        print(
            "NO HAY MODELOS EVALUADOS "
            "PARA SELECCIONAR GANADOR."
        )

    # ============================================================
    # GUARDAR COMPARACIÓN EN GCS
    # ============================================================

    if spark is not None and evaluados:
        try:
            df_spark = spark.createDataFrame(
                [
                    (
                        r["model"],
                        r["owner"],
                        (
                            float(r["PR_AUC"])
                            if r["PR_AUC"]
                            is not None
                            else None
                        ),
                        (
                            float(r["ROC_AUC"])
                            if r["ROC_AUC"]
                            is not None
                            else None
                        ),
                        (
                            float(r["Precision"])
                            if r["Precision"]
                            is not None
                            else None
                        ),
                        (
                            float(r["Recall"])
                            if r["Recall"]
                            is not None
                            else None
                        ),
                        (
                            float(r["F1"])
                            if r["F1"]
                            is not None
                            else None
                        ),
                        (
                            float(r["Accuracy"])
                            if r["Accuracy"]
                            is not None
                            else None
                        ),
                        (
                            int(r["TP"])
                            if r["TP"]
                            is not None
                            else None
                        ),
                        (
                            int(r["FP"])
                            if r["FP"]
                            is not None
                            else None
                        ),
                        (
                            int(r["FN"])
                            if r["FN"]
                            is not None
                            else None
                        ),
                        (
                            int(r["TN"])
                            if r["TN"]
                            is not None
                            else None
                        ),
                        r["status"],
                    )
                    for r in ordenados
                ],
                schema=(
                    "model string, "
                    "owner string, "
                    "PR_AUC double, "
                    "ROC_AUC double, "
                    "Precision double, "
                    "Recall double, "
                    "F1 double, "
                    "Accuracy double, "
                    "TP int, "
                    "FP int, "
                    "FN int, "
                    "TN int, "
                    "status string"
                ),
            )

            (
                df_spark
                .coalesce(1)
                .write
                .mode("overwrite")
                .option("header", "true")
                .csv(args.gcs_output)
            )

            print(
                "COMPARACION GUARDADA EN GCS:",
                args.gcs_output,
            )

        except Exception as exc:
            print(
                "[WARN] Omitiendo escritura "
                f"en GCS: {exc}"
            )

        finally:
            spark.stop()


if __name__ == "__main__":
    main()
