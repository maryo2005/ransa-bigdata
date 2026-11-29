from pathlib import Path

import matplotlib.pyplot as plt
import pandas as pd


# ============================================================
# CONFIGURACIÓN
# ============================================================

OUTPUT_DIR = Path("evidence/eda")
OUTPUT_DIR.mkdir(parents=True, exist_ok=True)


# ============================================================
# 1. DISTRIBUCIÓN DE LA VARIABLE OBJETIVO
# ============================================================

target = pd.DataFrame({
    "clase": ["Sin afectación (0)", "Con afectación (1)"],
    "registros": [6332, 726]
})

target["porcentaje"] = (
    target["registros"] / target["registros"].sum() * 100
)

target.to_csv(
    OUTPUT_DIR / "target_distribution.csv",
    index=False
)

plt.figure(figsize=(8, 5))
bars = plt.bar(
    target["clase"],
    target["registros"]
)

plt.title("Distribución de AFECTACION_TRAMO")
plt.ylabel("Número de tramos")
plt.xlabel("Clase")

for bar, value, pct in zip(
    bars,
    target["registros"],
    target["porcentaje"]
):
    plt.text(
        bar.get_x() + bar.get_width() / 2,
        bar.get_height(),
        f"{value:,}\n({pct:.2f}%)",
        ha="center",
        va="bottom"
    )

plt.tight_layout()
plt.savefig(
    OUTPUT_DIR / "01_distribucion_afectacion_tramo.png",
    dpi=200
)
plt.close()


# ============================================================
# 2. DISTRIBUCIÓN FIT / VALIDATION / TEST
# ============================================================

splits = pd.DataFrame({
    "particion": ["FIT", "VALIDATION", "TEST"],
    "total": [4501, 1126, 1431],
    "positivos": [465, 116, 145]
})

splits["negativos"] = (
    splits["total"] - splits["positivos"]
)

splits["porcentaje_positivos"] = (
    splits["positivos"] / splits["total"] * 100
)

splits.to_csv(
    OUTPUT_DIR / "split_distribution.csv",
    index=False
)

plt.figure(figsize=(8, 5))

bars = plt.bar(
    splits["particion"],
    splits["porcentaje_positivos"]
)

plt.title("Proporción de tramos afectados por partición")
plt.ylabel("Tramos afectados (%)")
plt.xlabel("Partición")
plt.ylim(0, 12)

for bar, pct in zip(
    bars,
    splits["porcentaje_positivos"]
):
    plt.text(
        bar.get_x() + bar.get_width() / 2,
        bar.get_height(),
        f"{pct:.2f}%",
        ha="center",
        va="bottom"
    )

plt.tight_layout()
plt.savefig(
    OUTPUT_DIR / "02_distribucion_particiones.png",
    dpi=200
)
plt.close()


# ============================================================
# 3. COBERTURA DE FUENTES HISTÓRICAS
# ============================================================

coverage = pd.DataFrame({
    "particion": [
        "FIT", "VALIDATION", "TEST"
    ],
    "total": [
        4501, 1126, 1431
    ],
    "accidentes": [
        1859, 448, 585
    ],
    "flujo_peajes": [
        1912, 448, 630
    ],
    "transporte_carga": [
        4464, 1126, 1396
    ]
})

for col in [
    "accidentes",
    "flujo_peajes",
    "transporte_carga"
]:
    coverage[f"{col}_pct"] = (
        coverage[col] /
        coverage["total"] *
        100
    )

coverage.to_csv(
    OUTPUT_DIR / "source_coverage.csv",
    index=False
)

plot_data = coverage.set_index("particion")[[
    "accidentes_pct",
    "flujo_peajes_pct",
    "transporte_carga_pct"
]]

plot_data.columns = [
    "Accidentes",
    "Flujo de peajes",
    "Transporte de carga"
]

ax = plot_data.plot(
    kind="bar",
    figsize=(9, 5)
)

plt.title(
    "Cobertura de información histórica por partición"
)
plt.ylabel("Cobertura (%)")
plt.xlabel("Partición")
plt.ylim(0, 110)
plt.xticks(rotation=0)
plt.legend(title="Fuente")

for container in ax.containers:
    ax.bar_label(
        container,
        fmt="%.1f%%",
        fontsize=8
    )

plt.tight_layout()
plt.savefig(
    OUTPUT_DIR / "03_cobertura_fuentes.png",
    dpi=200
)
plt.close()


# ============================================================
# RESUMEN
# ============================================================

print("EDA generado correctamente.")
print()
print("Archivos creados:")
for path in sorted(OUTPUT_DIR.iterdir()):
    print(f" - {path}")

# ============================================================
# 4. TAMAÑO DE PARTICIONES
# ============================================================

partition_sizes = pd.DataFrame({
    "partition": ["FIT", "VALIDATION", "TEST"],
    "total": [4501, 1126, 1431]
})

plt.figure(figsize=(8, 5))
bars = plt.bar(
    partition_sizes["partition"],
    partition_sizes["total"]
)

plt.title("Tamaño de las particiones de modelado")
plt.xlabel("Partición")
plt.ylabel("Número de registros")

for bar, value in zip(bars, partition_sizes["total"]):
    plt.text(
        bar.get_x() + bar.get_width() / 2,
        value + 20,
        f"{value:,}",
        ha="center",
        va="bottom"
    )

plt.tight_layout()
plt.savefig("evidence/eda/04_tamano_particiones.png")
plt.close()

partition_sizes.to_csv(
    "evidence/eda/partition_sizes.csv",
    index=False
)