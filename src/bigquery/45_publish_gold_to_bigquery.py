"""45_publish_gold_to_bigquery.py

Publica los datasets Gold analíticos desde GCS (Parquet) hacia BigQuery
en el dataset ransa_gold_analytics.
"""

import argparse
from google.cloud import bigquery


DEFAULT_PROJECT = "ransa-big-data-2026"
DEFAULT_DATASET = "ransa_gold_analytics"
DEFAULT_LOCATION = "southamerica-west1"

TABLAS_GOLD_GCS = {
    "hecho_riesgo_tramo": "gs://ransa-big-data-2026-lake/gold/tramos_riesgo_2026/*.parquet",
    "rutas_recomendadas": "gs://ransa-big-data-2026-lake/gold/rutas_recomendadas_2026/*.parquet",
}


def publicar_parquet_en_bigquery(
    client: bigquery.Client,
    dataset_ref: str,
    tabla: str,
    gcs_uri: str,
) -> None:
    table_id = f"{dataset_ref}.{tabla}"
    job_config = bigquery.LoadJobConfig(
        source_format=bigquery.SourceFormat.PARQUET,
        write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
    )
    load_job = client.load_table_from_uri(gcs_uri, table_id, job_config=job_config)
    load_job.result()
    destino = client.get_table(table_id)
    print(f"[OK] {table_id}: {destino.num_rows} filas cargadas.")


def main():
    parser = argparse.ArgumentParser(description="Carga resultados Gold Parquet en BigQuery.")
    parser.add_argument("--project-id", default=DEFAULT_PROJECT)
    parser.add_argument("--dataset", default=DEFAULT_DATASET)
    parser.add_argument("--location", default=DEFAULT_LOCATION)
    args = parser.parse_args()

    client = bigquery.Client(project=args.project_id, location=args.location)
    dataset_full = f"{args.project_id}.{args.dataset}"

    ds = bigquery.Dataset(dataset_full)
    ds.location = args.location
    client.create_dataset(ds, exists_ok=True)

    for nombre_tabla, uri in TABLAS_GOLD_GCS.items():
        publicar_parquet_en_bigquery(client, dataset_full, nombre_tabla, uri)


if __name__ == "__main__":
    main()
