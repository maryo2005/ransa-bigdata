import json
import time
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, when
from pyspark.ml.classification import GBTClassifier
from pyspark.ml.evaluation import BinaryClassificationEvaluator

FINAL_PATH = "gs://ransa-big-data-2026-lake/gold/dataset_modelado_final_2026/"
OUT_GCS = "gs://ransa-big-data-2026-lake/models/kiara"

BEST_CFG = {
    "maxIter": 50,
    "maxDepth": 6,
    "stepSize": 0.05,
    "subsamplingRate": 0.8,
    "seed": 42,
}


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
    spark = SparkSession.builder.appName("37_fit_final_gbt_and_test_2026").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    df_final = spark.read.parquet(FINAL_PATH).select(
        col("ID_TRAMO"),
        col("RUTA_JOIN"),
        col("SPLIT"),
        col("features"),
        col("label").cast("double").alias("label"),
        col("CLASS_WEIGHT").cast("double").alias("weight"),
    ).cache()

    train_df = df_final.filter(col("SPLIT") == "TRAIN").drop("SPLIT")
    test_df = df_final.filter(col("SPLIT") == "TEST").drop("SPLIT")

    t_final0 = time.perf_counter()
    final_gbt = GBTClassifier(
        featuresCol="features",
        labelCol="label",
        weightCol="weight",
        maxIter=BEST_CFG["maxIter"],
        maxDepth=BEST_CFG["maxDepth"],
        stepSize=BEST_CFG["stepSize"],
        subsamplingRate=BEST_CFG["subsamplingRate"],
        seed=BEST_CFG["seed"],
    )
    final_model = final_gbt.fit(train_df)
    final_train_seconds = round(time.perf_counter() - t_final0, 2)

    test_preds = final_model.transform(test_df).cache()
    test_metrics = evaluate_predictions(test_preds)

    baseline_preds = test_preds.withColumn("prediction", when(col("label") >= 0, 0.0).otherwise(0.0))
    baseline_metrics = evaluate_predictions(baseline_preds)

    final_model.write().overwrite().save(f"{OUT_GCS}/gbt_model_final")
    test_preds.select("ID_TRAMO", "RUTA_JOIN", "label", "prediction", "probability").write.mode("overwrite").parquet(
        f"{OUT_GCS}/test_predictions"
    )

    summary = {
        "model_family": "GBTClassifier",
        "owner": "kiara",
        "best_config": BEST_CFG,
        "final_train_seconds": final_train_seconds,
        "test_metrics": test_metrics,
        "baseline_always_0_test_metrics": baseline_metrics,
    }

    report_df = spark.createDataFrame([(json.dumps(summary, indent=2),)], ["report_json"])
    report_df.coalesce(1).write.mode("overwrite").text(f"{OUT_GCS}/metrics_report")

    print("=== FINAL REPORT ===")
    print(json.dumps(summary, indent=2))

    test_preds.unpersist()
    df_final.unpersist()
    spark.stop()


if __name__ == "__main__":
    main()
