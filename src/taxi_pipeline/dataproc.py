"""Run the Spark job on Dataproc Serverless (no cluster to create or delete)."""

from __future__ import annotations

import io
import logging
import time
import zipfile
from pathlib import Path

from taxi_pipeline.config import LakeLayout, Settings, YearMonth

log = logging.getLogger(__name__)

PACKAGE_DIR = Path(__file__).resolve().parent
RUNTIME_VERSION = "2.2"  # Spark 3.5, matches requirements.txt
CODE_PREFIX = "code"


def package_code(package_dir: Path = PACKAGE_DIR) -> bytes:
    """Zip the ``taxi_pipeline`` package so Spark executors can import it."""
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w", zipfile.ZIP_DEFLATED) as zf:
        for path in sorted(package_dir.glob("*.py")):
            zf.write(path, f"taxi_pipeline/{path.name}")
    return buffer.getvalue()


def job_args(settings: Settings, ym: YearMonth) -> list[str]:
    layout = LakeLayout(ym)
    return [
        f"--month={ym.label}",
        f"--raw-trips={settings.lake_uri(layout.raw_trips)}",
        f"--raw-zones={settings.lake_uri(layout.raw_zones)}",
        f"--clean-out={settings.lake_uri(layout.clean_trips)}",
        f"--quality-out={settings.lake_uri(layout.quality_report)}",
        f"--quarantine-out={settings.lake_uri(layout.quarantine)}",
        f"--max-reject-rate={settings.max_reject_rate}",
    ]


def upload_code(settings: Settings) -> tuple[str, str]:
    from google.cloud import storage

    bucket = storage.Client().bucket(settings.bucket)
    main_key = f"{CODE_PREFIX}/spark_job.py"
    zip_key = f"{CODE_PREFIX}/taxi_pipeline.zip"
    bucket.blob(main_key).upload_from_filename(str(PACKAGE_DIR / "spark_job.py"))
    bucket.blob(zip_key).upload_from_string(package_code(), content_type="application/zip")
    return f"gs://{settings.bucket}/{main_key}", f"gs://{settings.bucket}/{zip_key}"


def submit(settings: Settings, ym: YearMonth, timeout_s: int = 3600) -> str:
    """Submit one batch, wait for it, and raise if it did not succeed."""
    from google.cloud import dataproc_v1

    main_uri, zip_uri = upload_code(settings)
    client = dataproc_v1.BatchControllerClient(
        client_options={"api_endpoint": f"{settings.gcp_region}-dataproc.googleapis.com:443"}
    )
    execution = dataproc_v1.ExecutionConfig(
        subnetwork_uri=settings.dataproc_subnet or "",
        service_account=settings.dataproc_service_account or "",
    )
    batch = dataproc_v1.Batch(
        pyspark_batch=dataproc_v1.PySparkBatch(
            main_python_file_uri=main_uri,
            python_file_uris=[zip_uri],
            args=job_args(settings, ym),
        ),
        runtime_config=dataproc_v1.RuntimeConfig(
            version=RUNTIME_VERSION,
            # Smallest allowed shape: keeps a month of data well under $1.
            properties={
                "spark.driver.cores": "4",
                "spark.executor.cores": "4",
                "spark.executor.instances": "2",
                "spark.dynamicAllocation.maxExecutors": "2",
                "spark.sql.session.timeZone": "UTC",
            },
        ),
        environment_config=dataproc_v1.EnvironmentConfig(execution_config=execution),
    )
    batch_id = f"taxi-clean-{ym.label}-{int(time.time())}"
    parent = f"projects/{settings.gcp_project}/locations/{settings.gcp_region}"
    log.info("Submitting Dataproc batch %s", batch_id)
    operation = client.create_batch(parent=parent, batch=batch, batch_id=batch_id)
    result = operation.result(timeout=timeout_s)
    if result.state != dataproc_v1.Batch.State.SUCCEEDED:
        raise RuntimeError(f"Dataproc batch {batch_id} ended in {result.state.name}: {result.state_message}")
    log.info("Dataproc batch %s succeeded", batch_id)
    return batch_id
