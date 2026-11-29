"""Command-line entry point: ``python -m taxi_pipeline <step> --months 2024-01:2024-03``.

Steps: ingest -> transform -> load -> dbt. ``run`` does all four in order.
Airflow calls exactly these commands, so what you run by hand is what runs in production.
"""

from __future__ import annotations

import argparse
import logging
import os
import shutil
import subprocess
import sys
from pathlib import Path

from taxi_pipeline.config import DBT_PROJECT_DIR, LakeLayout, Settings, YearMonth, load_settings, month_range

log = logging.getLogger("taxi_pipeline")


# ---- steps ---------------------------------------------------------------
def step_ingest(settings: Settings, months: list[YearMonth]) -> None:
    from taxi_pipeline.ingest import ingest_month

    for ym in months:
        ingest_month(settings, ym)


def step_transform(settings: Settings, months: list[YearMonth]) -> None:
    if settings.spark_engine == "dataproc":
        from taxi_pipeline import dataproc

        for ym in months:
            dataproc.submit(settings, ym)
        return

    # Local Spark. In gcp mode this is the "hybrid" path: Spark runs on your laptop on the
    # cached raw files and the outputs are uploaded to the bucket afterwards.
    from taxi_pipeline.spark_job import JobArgs, build_spark, run

    spark = build_spark()
    try:
        for ym in months:
            layout = LakeLayout(ym)
            local = settings.local_path
            run(
                spark,
                JobArgs(
                    month=ym,
                    raw_trips=str(local(layout.raw_trips)),
                    raw_zones=str(local(layout.raw_zones)),
                    clean_out=str(local(layout.clean_trips)),
                    quality_out=str(local(layout.quality_report)),
                    quarantine_out=str(local(layout.quarantine)),
                    max_reject_rate=settings.max_reject_rate,
                ),
            )
            if settings.mode == "gcp":
                from taxi_pipeline import gcs

                for key in (layout.clean_trips, layout.quality_report, layout.quarantine):
                    gcs.replace_prefix(local(key), settings.lake_uri(key))
    finally:
        spark.stop()


def step_load(settings: Settings, months: list[YearMonth]) -> None:
    for ym in months:
        layout = LakeLayout(ym)
        if settings.mode == "gcp":
            from taxi_pipeline.load_bigquery import load_month

            load_month(settings, ym)
        else:
            from taxi_pipeline.load_duckdb import load_month

            load_month(
                settings.duckdb_path,
                settings.local_path(layout.clean_trips),
                settings.local_path(layout.quality_report),
                ym,
            )


def dbt_env(settings: Settings) -> dict[str, str]:
    env = dict(os.environ)
    if settings.mode == "gcp":
        env.update(
            DBT_TARGET="bigquery",
            RAW_SCHEMA=settings.raw_dataset,
            GCP_PROJECT_ID=settings.gcp_project or "",
            GCP_REGION=settings.gcp_region,
            BQ_ANALYTICS_DATASET=settings.analytics_dataset,
        )
    else:
        env.update(DBT_TARGET="local", RAW_SCHEMA="raw", DUCKDB_PATH=str(settings.duckdb_path))
    return env


def find_dbt() -> str:
    if os.environ.get("DBT_BIN"):
        return os.environ["DBT_BIN"]
    beside_python = Path(sys.executable).with_name("dbt")
    if beside_python.exists():
        return str(beside_python)
    found = shutil.which("dbt")
    if not found:
        raise SystemExit("dbt not found: run `make setup` or set DBT_BIN")
    return found


def step_dbt(settings: Settings, extra: list[str]) -> None:
    command = [
        find_dbt(),
        "build",
        "--project-dir",
        str(DBT_PROJECT_DIR),
        "--profiles-dir",
        str(DBT_PROJECT_DIR),
        *extra,
    ]
    log.info("Running %s", " ".join(command))
    subprocess.run(command, check=True, env=dbt_env(settings))


# ---- argument parsing ----------------------------------------------------
def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="taxi_pipeline", description=__doc__)
    parser.add_argument("--mode", choices=["local", "gcp"], help="overrides PIPELINE_MODE")
    parser.add_argument(
        "--engine", choices=["local", "dataproc"], help="where Spark runs; overrides SPARK_ENGINE"
    )
    sub = parser.add_subparsers(dest="step", required=True)
    for name in ("ingest", "transform", "load", "run"):
        p = sub.add_parser(name)
        p.add_argument("--months", required=True, help="YYYY-MM or an inclusive range YYYY-MM:YYYY-MM")
        if name == "run":
            p.add_argument("--skip-ingest", action="store_true", help="reuse files already in the lake")
    p = sub.add_parser("dbt", help="dbt build; extra arguments after -- go to dbt")
    p.add_argument("dbt_args", nargs=argparse.REMAINDER)
    return parser


def main(argv: list[str] | None = None) -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    args = build_parser().parse_args(argv)
    overrides = {"mode": args.mode, "spark_engine": args.engine}
    if args.mode == "local" and args.engine is None:
        overrides["spark_engine"] = "local"
    settings = load_settings(**overrides)
    log.info("Mode=%s, Spark engine=%s", settings.mode, settings.spark_engine)

    if args.step == "dbt":
        extra = [a for a in args.dbt_args if a != "--"]
        step_dbt(settings, extra)
        return

    months = month_range(args.months)
    if args.step in ("ingest", "run") and not getattr(args, "skip_ingest", False):
        step_ingest(settings, months)
    if args.step in ("transform", "run"):
        step_transform(settings, months)
    if args.step in ("load", "run"):
        step_load(settings, months)
    if args.step == "run":
        step_dbt(settings, [])
