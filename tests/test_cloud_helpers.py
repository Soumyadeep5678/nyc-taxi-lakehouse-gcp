import io
import zipfile

import pytest

from taxi_pipeline import dataproc, gcs
from taxi_pipeline.config import Settings, YearMonth
from taxi_pipeline.load_bigquery import month_bounds, partition_decorator

JAN = YearMonth(2024, 1)
DEC = YearMonth(2024, 12)


def test_partition_decorator_and_bounds():
    assert partition_decorator("p.ds.trips_clean", JAN) == "p.ds.trips_clean$202401"
    assert month_bounds(DEC) == ("2024-12-01", "2025-01-01")


def test_split_uri():
    assert gcs.split_uri("gs://bucket/a/b.parquet") == ("bucket", "a/b.parquet")
    with pytest.raises(ValueError):
        gcs.split_uri("s3://bucket/a")
    with pytest.raises(ValueError):
        gcs.split_uri("gs:///a")


def test_dataproc_job_args_point_at_the_bucket():
    settings = Settings(mode="gcp", gcp_project="p", bucket="lake", spark_engine="dataproc")
    args = dataproc.job_args(settings, JAN)
    assert "--month=2024-01" in args
    assert "--raw-trips=gs://lake/raw/yellow/2024-01/yellow_tripdata_2024-01.parquet" in args
    assert "--clean-out=gs://lake/clean/trips/2024-01" in args


def test_code_package_contains_the_modules():
    with zipfile.ZipFile(io.BytesIO(dataproc.package_code())) as zf:
        names = set(zf.namelist())
    assert {"taxi_pipeline/transforms.py", "taxi_pipeline/quality.py", "taxi_pipeline/config.py"} <= names


def test_bigquery_load_config():
    pytest.importorskip("google.cloud.bigquery")
    from taxi_pipeline.load_bigquery import trips_load_config

    config = trips_load_config()
    assert config.write_disposition == "WRITE_TRUNCATE"
    assert config.time_partitioning.field == "pickup_date"
    assert config.clustering_fields == ["pickup_zone_id", "payment_type"]
