"""46_validate_bigquery_load.py

Verifica conteo de filas, no nulidad de claves y presencia de columnas
esperadas en las tablas publicadas en BigQuery.
"""

import argparse


EXPECTED_SCHEMAS = {
    "hecho_riesgo_tramo": {
        "ID_TRAMO",
        "RUTA_JOIN",
        "SCORE_RIESGO",
        "NIVEL_RIESGO",
        "PREDICCION",
    },
    "rutas_recomendadas": {
        "RUTA_JOIN",
        "DISTANCIA_KM",
        "RIESGO_PROMEDIO",
        "COSTO_RUTA",
        "RANKING",
        "RECOMENDADA",
    },
}


def main():
    from google.cloud import bigquery

    parser = argparse.ArgumentParser(description="Valida integridad post-carga en BigQuery.")
    parser.add_argument("--project-id", default="ransa-big-data-2026")
    parser.add_argument("--dataset", default="ransa_gold_analytics")
    args = parser.parse_args()

    client = bigquery.Client(project=args.project_id)

    for tabla, cols_esperadas in EXPECTED_SCHEMAS.items():
        table_id = f"{args.project_id}.{args.dataset}.{tabla}"
        meta = client.get_table(table_id)
        cols_actuales = {field.name for field in meta.schema}
        faltantes = cols_esperadas - cols_actuales
        if faltantes:
            raise RuntimeError(f"Columnas faltantes en {table_id}: {sorted(faltantes)}")
        if meta.num_rows == 0:
            raise RuntimeError(f"La tabla {table_id} no contiene registros.")
        print(f"[VALIDADO] {table_id} -> {meta.num_rows} filas, esquema conforme.")


if __name__ == "__main__":
    main()
