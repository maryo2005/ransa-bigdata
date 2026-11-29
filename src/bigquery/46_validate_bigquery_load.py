"""46_validate_bigquery_load.py

Valida conteos, esquema y claves principales de las tablas
analíticas publicadas en BigQuery.
"""

import argparse
from google.cloud import bigquery


EXPECTED = {
    "hecho_riesgo_tramo": {
        "rows": 7058,
        "columns": {
            "ID_TRAMO",
            "RUTA_JOIN",
            "CODIGO_RUTA",
            "DEPARTAMENTO",
            "LONGITUD_KM",
            "GEOMETRIA_WKT",
            "LAT_INICIO",
            "LON_INICIO",
            "LAT_FIN",
            "LON_FIN",
            "RISK_SCORE",
            "MODEL_PREDICTION",
            "MODEL_NAME",
        },
        "not_null": {
            "ID_TRAMO",
            "RISK_SCORE",
        },
    },
    "rutas_recomendadas_detalle": {
        "rows": 639,
        "columns": {
            "SCENARIO",
            "SEQUENCE",
            "ID_TRAMO",
            "NODE_FROM",
            "NODE_TO",
            "RUTA_JOIN",
            "DEPARTAMENTO",
            "LONGITUD_KM",
            "RISK_SCORE",
            "RISK_EXPOSURE",
            "GEOMETRIA_WKT",
        },
        "not_null": {
            "SCENARIO",
            "SEQUENCE",
            "ID_TRAMO",
        },
    },
    "rutas_recomendadas": {
        "rows": 3,
        "columns": {
            "SCENARIO",
            "ORIGIN_NODE",
            "DESTINATION_NODE",
            "COST_FIELD",
            "TOTAL_DISTANCE_KM",
            "TOTAL_RISK_EXPOSURE",
            "WEIGHTED_RISK_SCORE",
            "N_SEGMENTS",
            "DISTANCE_INCREASE_PCT",
            "EXPOSURE_REDUCTION_PCT",
            "IS_RECOMMENDED",
        },
        "not_null": {
            "SCENARIO",
            "ORIGIN_NODE",
            "DESTINATION_NODE",
        },
    },
}


def validate_not_null(
    client: bigquery.Client,
    table_id: str,
    columns: set[str],
) -> None:
    conditions = " OR ".join(
        f"`{column}` IS NULL"
        for column in sorted(columns)
    )

    query = f"""
    SELECT COUNT(*) AS n
    FROM `{table_id}`
    WHERE {conditions}
    """

    result = list(client.query(query).result())
    null_count = result[0]["n"]

    if null_count != 0:
        raise RuntimeError(
            f"{table_id}: {null_count} filas presentan "
            "nulos en columnas obligatorias."
        )


def main():
    parser = argparse.ArgumentParser(
        description="Valida la publicación Gold en BigQuery."
    )
    parser.add_argument(
        "--project-id",
        default="ransa-big-data-2026",
    )
    parser.add_argument(
        "--dataset",
        default="ransa_gold_analytics",
    )
    parser.add_argument(
        "--location",
        default="southamerica-west1",
    )
    args = parser.parse_args()

    client = bigquery.Client(
        project=args.project_id,
        location=args.location,
    )

    for table_name, config in EXPECTED.items():
        table_id = (
            f"{args.project_id}."
            f"{args.dataset}."
            f"{table_name}"
        )

        table = client.get_table(table_id)

        actual_columns = {
            field.name
            for field in table.schema
        }

        missing = (
            config["columns"]
            - actual_columns
        )

        if missing:
            raise RuntimeError(
                f"Columnas faltantes en {table_id}: "
                f"{sorted(missing)}"
            )

        if table.num_rows != config["rows"]:
            raise RuntimeError(
                f"Conteo incorrecto en {table_id}: "
                f"esperado={config['rows']}, "
                f"obtenido={table.num_rows}"
            )

        validate_not_null(
            client,
            table_id,
            config["not_null"],
        )

        print(
            f"[VALIDADO] {table_id} -> "
            f"{table.num_rows} filas, "
            "esquema y claves conformes."
        )

    print("\nVALIDACION BIGQUERY COMPLETADA CORRECTAMENTE.")


if __name__ == "__main__":
    main()
