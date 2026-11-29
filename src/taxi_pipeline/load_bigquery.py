"""Cloud warehouse: load one clean month from GCS into BigQuery, then reconcile.

Idempotent: each run replaces exactly one monthly partition (``trips_clean$YYYYMM``),
so re-running January never duplicates rows and never touches February.
"""

from __future__ import annotations

import logging

from taxi_pipeline import gcs
from taxi_pipeline.config import LakeLayout, Settings, YearMonth
from taxi_pipeline.quality import parse_report, reconcile, report_row

log = logging.getLogger(__name__)

TRIPS_TABLE = "trips_clean"
QUALITY_TABLE = "quality_reports"
CLUSTER_FIELDS = ["pickup_zone_id", "payment_type"]


def partition_decorator(table_id: str, ym: YearMonth) -> str:
    """``project.ds.trips_clean$202401``: targets a single monthly partition."""
    return f"{table_id}${ym.year:04d}{ym.month:02d}"


def month_bounds(ym: YearMonth) -> tuple[str, str]:
    return f"{ym.label}-01", f"{ym.next().label}-01"


def trips_load_config():
    from google.cloud import bigquery

    return bigquery.LoadJobConfig(
        source_format=bigquery.SourceFormat.PARQUET,
        write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
        time_partitioning=bigquery.TimePartitioning(
            type_=bigquery.TimePartitioningType.MONTH, field="pickup_date"
        ),
        clustering_fields=CLUSTER_FIELDS,
    )


def quality_schema():
    from google.cloud import bigquery

    f = bigquery.SchemaField
    return [
        f("year_month", "INT64"),
        f("input_rows", "INT64"),
        f("duplicates_removed", "INT64"),
        f("rejected_rows", "INT64"),
        f("output_rows", "INT64"),
        f("reject_rate", "FLOAT64"),
        f("rejected_by_reason", "STRING"),
        f("passed", "BOOL"),
        f("processed_at", "TIMESTAMP"),
    ]


def load_month(settings: Settings, ym: YearMonth, client=None) -> dict:
    from google.api_core.exceptions import NotFound
    from google.cloud import bigquery

    client = client or bigquery.Client(project=settings.gcp_project)
    layout = LakeLayout(ym)
    dataset_id = f"{settings.gcp_project}.{settings.raw_dataset}"
    dataset = bigquery.Dataset(dataset_id)
    dataset.location = settings.gcp_region
    client.create_dataset(dataset, exists_ok=True)

    report = parse_report(gcs.read_first_text(settings.lake_uri(layout.quality_report)))
    table_id = f"{dataset_id}.{TRIPS_TABLE}"
    try:
        client.get_table(table_id)
        destination = partition_decorator(table_id, ym)
    except NotFound:  # first load creates the partitioned, clustered table
        destination = table_id

    source = settings.lake_uri(layout.clean_trips) + "/*.parquet"
    log.info("Loading %s -> %s", source, destination)
    job = client.load_table_from_uri(source, destination, job_config=trips_load_config())
    job.result()

    start, end = month_bounds(ym)
    count_job = client.query(
        f"select count(*) as n from `{table_id}` where pickup_date >= @start and pickup_date < @end",
        job_config=bigquery.QueryJobConfig(
            query_parameters=[
                bigquery.ScalarQueryParameter("start", "DATE", start),
                bigquery.ScalarQueryParameter("end", "DATE", end),
            ]
        ),
    )
    in_table = next(iter(count_job.result()))["n"]
    reconcile(expected=report["output_rows"], load_job=job.output_rows, table=in_table)

    _upsert_quality_report(client, dataset_id, report)
    log.info("Loaded %s rows for %s into %s", in_table, ym.label, table_id)
    return {"month": ym.label, "rows_loaded": in_table, "expected": report["output_rows"]}


def _upsert_quality_report(client, dataset_id: str, report: dict) -> None:
    from google.api_core.exceptions import NotFound
    from google.cloud import bigquery

    table_id = f"{dataset_id}.{QUALITY_TABLE}"
    try:
        client.get_table(table_id)
        client.query(
            f"delete from `{table_id}` where year_month = @ym",
            job_config=bigquery.QueryJobConfig(
                query_parameters=[bigquery.ScalarQueryParameter("ym", "INT64", report["year_month"])]
            ),
        ).result()
    except NotFound:
        pass
    client.load_table_from_json(
        [report_row(report)],
        table_id,
        job_config=bigquery.LoadJobConfig(
            schema=quality_schema(), write_disposition=bigquery.WriteDisposition.WRITE_APPEND
        ),
    ).result()
