import json
import time
from pyspark.sql import SparkSession
from pyspark.sql.functions import col
from pyspark.ml.classification import GBTClassifier
from pyspark.ml.evaluation import BinaryClassificationEvaluator

TUNING_PATH = "gs://ransa-big-data-2026-lake/gold/dataset_tuning_fit_validation_2026/"
OUT_GCS = "gs://ransa-big-data-2026-lake/models/kiara"


def evaluate_predictions(pred_df, label_col="label", raw_col="rawPrediction", pred_col="prediction"):
    pr_eval = BinaryClassificationEvaluator(labelCol=label_col, rawPredictionCol=raw_col, metricName="areaUnderPR")
    roc_eval = BinaryClassificationEvaluator(labelCol=label_col, rawPredictionCol=raw_col, metricName="areaUnderROC")

    pr_auc = float(pr_eval.evaluate(pred_df))
    roc_auc = float(roc_eval.evaluate(pred_df))

    tp = pred_df.filter((col(label_col) == 1.0) & (col(pred_col) == 1.0)).count()
    tn = pred_df.filter((col(label_col) == 0.0) & (col(pred_col) == 0.0)).count()
    fp = pred_df.filter((col(label_col) == 0.0) & (col(pred_col) == 1.0)).count()
    fn = pred_df.filter((col(label_col) == 1.0) & (col(pred_col) == 0.0)).count()

    total = tp + tn + fp + fn
    accuracy = (tp + tn) / total if total > 0 else 0.0
    precision = tp / (tp + fp) if (tp + fp) > 0 else 0.0
    recall = tp / (tp + fn) if (tp + fn) > 0 else 0.0
    f1 = (2 * precision * recall) / (precision + recall) if (precision + recall) > 0 else 0.0

    return {
        "pr_auc": pr_auc,
        "roc_auc": roc_auc,
        "precision": precision,
        "recall": recall,
        "f1": f1,
        "accuracy": accuracy,
        "confusion_matrix": {"tp": tp, "fp": fp, "fn": fn, "tn": tn},
    }


def main():
    spark = SparkSession.builder.appName("tune-gbt-kiara-ransa").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    df_tuning = spark.read.parquet(TUNING_PATH).select(
        col("PARTITION"),
        col("features"),
        col("label").cast("double").alias("label"),
        col("CLASS_WEIGHT_TUNING").cast("double").alias("weight"),
    ).cache()

    fit_df = df_tuning.filter(col("PARTITION") == "FIT").drop("PARTITION")
    val_df = df_tuning.filter(col("PARTITION") == "VALIDATION").drop("PARTITION")

    candidates = [
        {"maxIter": 30, "maxDepth": 4, "stepSize": 0.1, "subsamplingRate": 0.8, "seed": 42},
        {"maxIter": 50, "maxDepth": 5, "stepSize": 0.1, "subsamplingRate": 0.8, "seed": 42},
        {"maxIter": 50, "maxDepth": 6, "stepSize": 0.05, "subsamplingRate": 0.8, "seed": 42},
        {"maxIter": 80, "maxDepth": 5, "stepSize": 0.05, "subsamplingRate": 0.8, "seed": 42},
    ]

    tuning_results = []
    best_cfg = None
    best_val_pr_auc = -1.0

    for cfg in candidates:
        t0 = time.perf_counter()
        gbt = GBTClassifier(
            featuresCol="features",
            labelCol="label",
            weightCol="weight",
            maxIter=cfg["maxIter"],
            maxDepth=cfg["maxDepth"],
            stepSize=cfg["stepSize"],
            subsamplingRate=cfg["subsamplingRate"],
            seed=cfg["seed"],
        )
        model = gbt.fit(fit_df)
        val_preds = model.transform(val_df)
        metrics = evaluate_predictions(val_preds)
        elapsed = time.perf_counter() - t0

        record = {**cfg, **metrics, "train_val_seconds": round(elapsed, 2)}
        tuning_results.append(record)
        print("VALIDATION CANDIDATE:", json.dumps(record))

        if metrics["pr_auc"] > best_val_pr_auc:
            best_val_pr_auc = metrics["pr_auc"]
            best_cfg = cfg

    df_tuning.unpersist()

    tuning_summary = {
        "model_family": "GBTClassifier",
        "owner": "kiara",
        "best_config": best_cfg,
        "best_val_pr_auc": best_val_pr_auc,
        "tuning_validation_results": tuning_results,
    }

    tuning_df = spark.createDataFrame([(json.dumps(tuning_summary, indent=2),)], ["tuning_json"])
    tuning_df.coalesce(1).write.mode("overwrite").text(f"{OUT_GCS}/tuning_report")

    print("=== TUNING REPORT ===")
    print(json.dumps(tuning_summary, indent=2))
    spark.stop()


if __name__ == "__main__":
    main()
