"""Spark job: clean one month of raw taxi trips.

Runs the same way on a laptop (``python -m taxi_pipeline transform``) and on Dataproc
Serverless (this file is the batch's main file; the package is shipped as a zip).

Outputs, all overwritten on every run so a month can be re-run safely:

* ``clean/trips/YYYY-MM/``  - clean trips, Parquet
* ``quarantine/YYYY-MM/``   - rejected rows with their ``reject_reason``, Parquet
* ``quality/YYYY-MM/``      - one-line JSON quality report
"""

from __future__ import annotations

import argparse
import json
import logging
import os
from dataclasses import dataclass

from pyspark.sql import SparkSession

from taxi_pipeline.config import YearMonth
from taxi_pipeline.quality import build_quality_report, enforce_quality_gate
from taxi_pipeline.transforms import (
    add_reject_reason,
    deduplicate,
    join_zones,
    normalize_schema,
    read_zones,
    split_clean_and_rejected,
)

log = logging.getLogger(__name__)


@dataclass(frozen=True)
class JobArgs:
    month: YearMonth
    raw_trips: str
    raw_zones: str
    clean_out: str
    quality_out: str
    quarantine_out: str
    max_reject_rate: float = 0.10


def build_spark(app_name: str = "nyc-taxi-clean") -> SparkSession:
    builder = (
        SparkSession.builder.appName(app_name)
        # One time zone everywhere: TLC timestamps are NYC wall-clock times with no zone,
        # and we keep them exactly as recorded.
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", os.environ.get("SPARK_SHUFFLE_PARTITIONS", "32"))
    )
    if "SPARK_DRIVER_MEMORY" in os.environ:  # only matters for local runs
        builder = builder.config("spark.driver.memory", os.environ["SPARK_DRIVER_MEMORY"])
    return builder.getOrCreate()


def run(spark: SparkSession, args: JobArgs) -> dict:
    ym = args.month
    log.info("Cleaning %s from %s", ym.label, args.raw_trips)

    raw = normalize_schema(spark.read.parquet(args.raw_trips))
    zones = read_zones(spark.read.option("header", True).csv(args.raw_zones))

    input_rows = raw.count()
    deduped = deduplicate(raw).cache()
    deduplicated_rows = deduped.count()

    flagged = add_reject_reason(join_zones(deduped, zones), ym).cache()
    reason_counts = {
        row["reject_reason"]: row["count"] for row in flagged.groupBy("reject_reason").count().collect()
    }

    report = build_quality_report(
        year_month=ym.as_int,
        input_rows=input_rows,
        deduplicated_rows=deduplicated_rows,
        reason_counts=reason_counts,
        max_reject_rate=args.max_reject_rate,
    )
    log.info("Quality report: %s", json.dumps(report))

    clean, rejected = split_clean_and_rejected(flagged, ym)

    # The report and the quarantine are written even when the gate fails, so you can see why.
    rejected.write.mode("overwrite").parquet(args.quarantine_out)
    spark.createDataFrame([(json.dumps(report),)], "value string").coalesce(1).write.mode("overwrite").text(
        args.quality_out
    )

    enforce_quality_gate(report)  # raises before anything is published

    clean.write.mode("overwrite").parquet(args.clean_out)
    flagged.unpersist()
    deduped.unpersist()
    log.info("Wrote %s clean rows to %s", report["output_rows"], args.clean_out)
    return report


def parse_args(argv: list[str] | None = None) -> JobArgs:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--month", required=True, help="YYYY-MM")
    parser.add_argument("--raw-trips", required=True)
    parser.add_argument("--raw-zones", required=True)
    parser.add_argument("--clean-out", required=True)
    parser.add_argument("--quality-out", required=True)
    parser.add_argument("--quarantine-out", required=True)
    parser.add_argument("--max-reject-rate", type=float, default=0.10)
    ns = parser.parse_args(argv)
    return JobArgs(
        month=YearMonth.parse(ns.month),
        raw_trips=ns.raw_trips,
        raw_zones=ns.raw_zones,
        clean_out=ns.clean_out,
        quality_out=ns.quality_out,
        quarantine_out=ns.quarantine_out,
        max_reject_rate=ns.max_reject_rate,
    )


def main(argv: list[str] | None = None) -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    args = parse_args(argv)
    spark = build_spark()
    try:
        run(spark, args)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
