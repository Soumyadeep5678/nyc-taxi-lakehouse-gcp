"""Spark tests: each quality rule on hand-made rows. Skipped automatically without Java."""

from __future__ import annotations

import json
from datetime import datetime, timedelta

import pytest

from taxi_pipeline.config import YearMonth
from taxi_pipeline.quality import REJECT_REASONS

pytestmark = pytest.mark.spark

JAN = YearMonth(2024, 1)
T0 = datetime(2024, 1, 15, 8, 30)


def raw_trip(**overrides) -> dict:
    """One valid trip in TLC column names; override fields to break a rule."""
    trip = {
        "VendorID": 2,
        "tpep_pickup_datetime": T0,
        "tpep_dropoff_datetime": T0 + timedelta(minutes=20),
        "passenger_count": 1.0,  # TLC stores this as a double
        "trip_distance": 3.5,
        "RatecodeID": 1.0,
        "store_and_fwd_flag": "N",
        "PULocationID": 161,
        "DOLocationID": 237,
        "payment_type": 1,
        "fare_amount": 20.0,
        "extra": 1.0,
        "mta_tax": 0.5,
        "tip_amount": 4.0,
        "tolls_amount": 0.0,
        "improvement_surcharge": 1.0,
        "total_amount": 29.0,
        "congestion_surcharge": 2.5,
        "airport_fee": 0.0,  # lower case, as in some TLC years
    }
    trip.update(overrides)
    return trip


@pytest.fixture()
def zones(spark):
    from taxi_pipeline.transforms import read_zones

    rows = [(161, "Manhattan"), (237, "Manhattan"), (132, "Queens")]
    df = spark.createDataFrame(rows, "LocationID int, Borough string")
    return read_zones(df)


def flag(spark, zones, trips):
    from taxi_pipeline.transforms import add_reject_reason, join_zones, normalize_schema

    raw = spark.createDataFrame(trips)
    return add_reject_reason(join_zones(normalize_schema(raw), zones), JAN)


CASES = {
    "valid": (raw_trip(), None),
    "missing_timestamp": (raw_trip(tpep_dropoff_datetime=None), "missing_timestamp"),
    "december": (
        raw_trip(tpep_pickup_datetime=datetime(2023, 12, 31, 23), tpep_dropoff_datetime=datetime(2024, 1, 1)),
        "pickup_outside_month",
    ),
    "clock_error": (raw_trip(tpep_dropoff_datetime=T0 - timedelta(minutes=1)), "non_positive_duration"),
    "seven_hours": (raw_trip(tpep_dropoff_datetime=T0 + timedelta(hours=7)), "duration_over_6h"),
    "zero_distance": (raw_trip(trip_distance=0.0), "non_positive_distance"),
    "far": (raw_trip(trip_distance=250.0), "distance_over_200mi"),
    "refund": (raw_trip(fare_amount=-20.0, total_amount=-29.0), "negative_amount"),
    "huge_total": (raw_trip(total_amount=5000.0), "total_over_1000"),
    "bad_zone": (raw_trip(PULocationID=999), "unknown_zone_id"),
}


def test_every_rule_tags_the_right_rows(spark, zones):
    names = list(CASES)
    trips = [dict(CASES[n][0], VendorID=i) for i, n in enumerate(names)]  # VendorID = case index
    result = {r["vendor_id"]: r["reject_reason"] for r in flag(spark, zones, trips).collect()}
    for i, name in enumerate(names):
        assert result[i] == CASES[name][1], name
    tested = {expected for _, expected in CASES.values() if expected}
    assert tested == set(REJECT_REASONS)  # a new rule must get a test case


def test_normalize_schema_handles_name_and_type_drift(spark):
    from taxi_pipeline.transforms import OUTPUT_COLUMNS, SCHEMA, normalize_schema

    df = normalize_schema(spark.createDataFrame([raw_trip()]))
    assert df.columns == list(SCHEMA)
    row = df.first()
    assert row["passenger_count"] == 1 and isinstance(row["passenger_count"], int)
    assert row["airport_fee"] == 0.0  # matched "airport_fee" to "Airport_fee"
    assert set(SCHEMA) <= set(OUTPUT_COLUMNS)  # every source column reaches the output


def test_missing_required_column_fails_fast(spark):
    from taxi_pipeline.transforms import normalize_schema

    trip = raw_trip()
    del trip["PULocationID"]
    with pytest.raises(ValueError, match="pickup_zone_id"):
        normalize_schema(spark.createDataFrame([trip]))


def test_duplicates_are_removed(spark):
    from taxi_pipeline.transforms import deduplicate, normalize_schema

    df = normalize_schema(spark.createDataFrame([raw_trip(), raw_trip(), raw_trip(trip_distance=4.0)]))
    assert deduplicate(df).count() == 2


def test_derived_columns(spark, zones):
    from taxi_pipeline.transforms import OUTPUT_COLUMNS, split_clean_and_rejected

    flagged = flag(spark, zones, [raw_trip(), raw_trip(trip_distance=0.0)])
    clean, rejected = split_clean_and_rejected(flagged, JAN)
    assert rejected.count() == 1
    row = clean.first()
    assert clean.columns == OUTPUT_COLUMNS
    assert row["year_month"] == 202401
    assert row["trip_duration_min"] == 20.0
    assert row["avg_speed_mph"] == 10.5
    assert row["pickup_hour"] == 8
    assert row["pickup_day_of_week"] == 2  # 15 Jan 2024 was a Monday
    assert row["is_weekend"] is False
    assert row["tip_pct"] == 20.0
    assert row["pickup_borough"] == "Manhattan"
    assert len(row["trip_id"]) == 64


def test_cash_trips_have_no_tip_pct(spark, zones):
    from taxi_pipeline.transforms import split_clean_and_rejected

    clean, _ = split_clean_and_rejected(flag(spark, zones, [raw_trip(payment_type=2, tip_amount=0.0)]), JAN)
    assert clean.first()["tip_pct"] is None


def test_spark_job_end_to_end(spark, tmp_path):
    """Synthetic month -> spark_job.run -> clean files, quarantine and a quality report."""
    import pyarrow.parquet as pq
    from make_sample_data import ZONES_SEED, generate

    from taxi_pipeline.spark_job import JobArgs, run

    raw = tmp_path / "raw.parquet"
    pq.write_table(generate(2024, 1, rows=3000), raw)
    args = JobArgs(
        month=JAN,
        raw_trips=str(raw),
        raw_zones=str(ZONES_SEED),
        clean_out=str(tmp_path / "clean"),
        quality_out=str(tmp_path / "quality"),
        quarantine_out=str(tmp_path / "quarantine"),
    )
    report = run(spark, args)

    assert report["passed"]
    assert report["duplicates_removed"] == 30
    assert spark.read.parquet(args.clean_out).count() == report["output_rows"]
    assert spark.read.parquet(args.quarantine_out).count() == report["rejected_rows"]
    written = json.loads(next((tmp_path / "quality").glob("part-*")).read_text())
    assert written["output_rows"] == report["output_rows"]
