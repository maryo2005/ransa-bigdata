"""45_publish_gold_to_bigquery.py

Publica los datasets Gold analíticos finales desde GCS (Parquet)
hacia BigQuery en el dataset ransa_gold_analytics.
"""

import argparse
from google.cloud import bigquery


DEFAULT_PROJECT = "ransa-big-data-2026"
DEFAULT_DATASET = "ransa_gold_analytics"
DEFAULT_LOCATION = "southamerica-west1"

TABLAS_GOLD_GCS = {
    "hecho_riesgo_tramo": (
        "gs://ransa-big-data-2026-lake/"
        "gold/riesgo_tramos_geoespacial_2026/*.parquet"
    ),
    "rutas_recomendadas_detalle": (
        "gs://ransa-big-data-2026-lake/"
        "gold/rutas_recomendadas_demo_2026/*.parquet"
    ),
    "rutas_recomendadas": (
        "gs://ransa-big-data-2026-lake/"
        "gold/rutas_recomendadas_resumen_2026/*.parquet"
    ),
}


def publicar_parquet_en_bigquery(
    client: bigquery.Client,
    dataset_ref: str,
    tabla: str,
    gcs_uri: str,
) -> None:
    table_id = f"{dataset_ref}.{tabla}"

    print(f"\nCargando {tabla}")
    print(f"Origen: {gcs_uri}")
    print(f"Destino: {table_id}")

    job_config = bigquery.LoadJobConfig(
        source_format=bigquery.SourceFormat.PARQUET,
        write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
    )

    load_job = client.load_table_from_uri(
        gcs_uri,
        table_id,
        job_config=job_config,
    )
    load_job.result()

    destino = client.get_table(table_id)
    print(f"[OK] {table_id}: {destino.num_rows} filas cargadas.")


def main():
    parser = argparse.ArgumentParser(
        description="Carga los Gold analíticos finales en BigQuery."
    )
    parser.add_argument("--project-id", default=DEFAULT_PROJECT)
    parser.add_argument("--dataset", default=DEFAULT_DATASET)
    parser.add_argument("--location", default=DEFAULT_LOCATION)
    args = parser.parse_args()

    client = bigquery.Client(
        project=args.project_id,
        location=args.location,
    )

    dataset_full = f"{args.project_id}.{args.dataset}"

    dataset = bigquery.Dataset(dataset_full)
    dataset.location = args.location

    client.create_dataset(dataset, exists_ok=True)

    print(f"Dataset BigQuery listo: {dataset_full}")

    for nombre_tabla, uri in TABLAS_GOLD_GCS.items():
        publicar_parquet_en_bigquery(
            client,
            dataset_full,
            nombre_tabla,
            uri,
        )

    print("\nCarga BigQuery completada.")


if __name__ == "__main__":
    main()
