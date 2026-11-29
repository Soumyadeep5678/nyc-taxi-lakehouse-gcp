import pytest

from taxi_pipeline.config import LakeLayout, Settings, YearMonth, load_settings, month_range


def test_year_month_parse_and_labels():
    ym = YearMonth.parse("2024-01")
    assert ym.label == "2024-01"
    assert ym.as_int == 202401
    assert YearMonth(2024, 12).next() == YearMonth(2025, 1)


@pytest.mark.parametrize("bad", ["2024-13", "2024-1", "24-01", "2008-12", "2024/01"])
def test_year_month_rejects_bad_input(bad):
    with pytest.raises(ValueError):
        YearMonth.parse(bad)


def test_month_range_is_inclusive_and_crosses_years():
    months = month_range("2023-11:2024-02")
    assert [m.label for m in months] == ["2023-11", "2023-12", "2024-01", "2024-02"]
    assert month_range("2024-05") == [YearMonth(2024, 5)]
    with pytest.raises(ValueError):
        month_range("2024-03:2024-01")


def test_layout_keys():
    layout = LakeLayout(YearMonth(2024, 1))
    assert layout.raw_trips == "raw/yellow/2024-01/yellow_tripdata_2024-01.parquet"
    assert layout.clean_trips == "clean/trips/2024-01"
    assert layout.quality_report == "quality/2024-01"


def test_lake_uri_depends_on_mode(tmp_path):
    local = Settings(data_dir=tmp_path)
    assert local.lake_uri("clean/trips/2024-01") == str(tmp_path / "lake" / "clean/trips/2024-01")
    cloud = Settings(mode="gcp", gcp_project="p", bucket="b", spark_engine="dataproc")
    assert cloud.lake_uri("clean/trips/2024-01") == "gs://b/clean/trips/2024-01"


def test_gcp_mode_requires_project_and_bucket():
    with pytest.raises(ValueError, match="GCP_PROJECT_ID, GCS_BUCKET"):
        Settings(mode="gcp")


def test_dataproc_engine_needs_gcp_mode():
    with pytest.raises(ValueError, match="dataproc"):
        Settings(mode="local", spark_engine="dataproc")


def test_load_settings_reads_environment(monkeypatch):
    monkeypatch.setenv("PIPELINE_MODE", "gcp")
    monkeypatch.setenv("GCP_PROJECT_ID", "my-project")
    monkeypatch.setenv("GCS_BUCKET", "my-bucket")
    monkeypatch.setenv("MAX_REJECT_RATE", "0.05")
    settings = load_settings()
    assert settings.spark_engine == "dataproc"  # default engine for gcp mode
    assert settings.max_reject_rate == 0.05
    assert load_settings(spark_engine="local").spark_engine == "local"
