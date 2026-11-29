from pathlib import Path

import matplotlib.pyplot as plt
import pandas as pd


REPO_ROOT = Path(__file__).resolve().parents[2]

INPUT_CSV = (
    REPO_ROOT
    / "evidence"
    / "modeling"
    / "model_comparison.csv"
)

OUTPUT_DIR = (
    REPO_ROOT
    / "evidence"
    / "modeling"
)

OUTPUT_DIR.mkdir(
    parents=True,
    exist_ok=True,
)


# ============================================================
# CARGAR RESULTADOS
# ============================================================

df = pd.read_csv(INPUT_CSV)

metric_cols = [
    "PR_AUC",
    "ROC_AUC",
    "Precision",
    "Recall",
    "F1",
    "Accuracy",
]

for col in metric_cols:
    df[col] = pd.to_numeric(
        df[col],
        errors="coerce",
    )

df = df.dropna(
    subset=["PR_AUC"]
).copy()

df = df.sort_values(
    "PR_AUC",
    ascending=False,
).reset_index(drop=True)


# Nombres más legibles
name_map = {
    "RandomForest": "Random Forest",
    "DecisionTree": "Decision Tree",
    "LogisticRegression": "Logistic Regression",
    "GBTClassifier": "GBT",
}

df["Modelo"] = (
    df["model"]
    .map(name_map)
    .fillna(df["model"])
)


# ============================================================
# 1. COMPARACIÓN PR-AUC
# ============================================================

plt.figure(
    figsize=(9, 5)
)

bars = plt.bar(
    df["Modelo"],
    df["PR_AUC"],
)

plt.title(
    "Comparación de modelos según PR-AUC en TEST"
)

plt.xlabel(
    "Modelo"
)

plt.ylabel(
    "PR-AUC"
)

plt.ylim(
    0,
    max(df["PR_AUC"]) * 1.25,
)

plt.xticks(
    rotation=15,
)

for bar, value in zip(
    bars,
    df["PR_AUC"],
):
    plt.text(
        bar.get_x()
        + bar.get_width() / 2,
        bar.get_height(),
        f"{value:.4f}",
        ha="center",
        va="bottom",
    )

plt.tight_layout()

plt.savefig(
    OUTPUT_DIR
    / "01_pr_auc_comparison.png",
    dpi=200,
)

plt.close()


# ============================================================
# 2. COMPARACIÓN DE MÉTRICAS PRINCIPALES
# ============================================================

metrics = [
    "PR_AUC",
    "Precision",
    "Recall",
    "F1",
]

plot_df = (
    df.set_index("Modelo")[metrics]
)

ax = plot_df.plot(
    kind="bar",
    figsize=(11, 6),
)

plt.title(
    "Comparación de métricas de clasificación en TEST"
)

plt.xlabel(
    "Modelo"
)

plt.ylabel(
    "Valor de la métrica"
)

plt.ylim(
    0,
    0.55,
)

plt.xticks(
    rotation=15,
)

plt.legend(
    title="Métrica"
)

for container in ax.containers:
    ax.bar_label(
        container,
        fmt="%.3f",
        fontsize=8,
    )

plt.tight_layout()

plt.savefig(
    OUTPUT_DIR
    / "02_metrics_comparison.png",
    dpi=200,
)

plt.close()


# ============================================================
# 3. RESUMEN DE GANADOR
# ============================================================

winner = df.iloc[0]

summary = pd.DataFrame(
    [
        {
            "winner": winner["Modelo"],
            "criterion": "PR_AUC",
            "PR_AUC": winner["PR_AUC"],
            "ROC_AUC": winner["ROC_AUC"],
            "Precision": winner["Precision"],
            "Recall": winner["Recall"],
            "F1": winner["F1"],
            "Accuracy": winner["Accuracy"],
        }
    ]
)

summary.to_csv(
    OUTPUT_DIR
    / "winner_summary.csv",
    index=False,
)


print(
    "Graficas de comparacion generadas correctamente."
)

print()

print(
    "GANADOR:",
    winner["Modelo"],
)

print(
    "PR-AUC:",
    f"{winner['PR_AUC']:.4f}",
)

print()

print("Archivos generados:")

for name in [
    "01_pr_auc_comparison.png",
    "02_metrics_comparison.png",
    "winner_summary.csv",
]:
    print(
        " -",
        OUTPUT_DIR / name,
    )