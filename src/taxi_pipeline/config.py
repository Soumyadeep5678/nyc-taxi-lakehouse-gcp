"""Settings and data-lake layout, shared by every pipeline step.

The pipeline runs in two modes:

* ``local`` - everything on your laptop: files under ``data/lake``, warehouse in DuckDB.
* ``gcp``   - Cloud Storage data lake, Dataproc Serverless for Spark, BigQuery warehouse.

Both modes use the same folder layout, so the same code path is exercised everywhere.
"""

from __future__ import annotations

import os
import re
from dataclasses import dataclass
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]
DBT_PROJECT_DIR = PROJECT_ROOT / "dbt" / "nyc_taxi"

VALID_MODES = ("local", "gcp")
VALID_ENGINES = ("local", "dataproc")

_MONTH_RE = re.compile(r"^(\d{4})-(\d{2})$")


@dataclass(frozen=True, order=True)
class YearMonth:
    """One calendar month of TLC data, e.g. ``YearMonth(2024, 1)``."""

    year: int
    month: int

    def __post_init__(self) -> None:
        # Yellow-taxi trip records start in January 2009.
        if not 2009 <= self.year <= 2100:
            raise ValueError(f"year out of range: {self.year}")
        if not 1 <= self.month <= 12:
            raise ValueError(f"month out of range: {self.month}")

    @classmethod
    def parse(cls, text: str) -> YearMonth:
        match = _MONTH_RE.match(text.strip())
        if not match:
            raise ValueError(f"expected YYYY-MM, got {text!r}")
        return cls(int(match.group(1)), int(match.group(2)))

    @property
    def label(self) -> str:
        """``2024-01``: used in file names and folder names."""
        return f"{self.year:04d}-{self.month:02d}"

    @property
    def as_int(self) -> int:
        """``202401``: the ``year_month`` column value."""
        return self.year * 100 + self.month

    def next(self) -> YearMonth:
        if self.month == 12:
            return YearMonth(self.year + 1, 1)
        return YearMonth(self.year, self.month + 1)


def month_range(spec: str) -> list[YearMonth]:
    """Parse ``2024-01`` or an inclusive range ``2024-01:2024-03``."""
    if ":" not in spec:
        return [YearMonth.parse(spec)]
    start_text, end_text = spec.split(":", 1)
    start, end = YearMonth.parse(start_text), YearMonth.parse(end_text)
    if end < start:
        raise ValueError(f"range end {end.label} is before start {start.label}")
    months, current = [], start
    while current <= end:
        months.append(current)
        current = current.next()
    return months


@dataclass(frozen=True)
class LakeLayout:
    """Relative keys inside the lake (a local folder or a GCS bucket)."""

    ym: YearMonth

    @property
    def raw_trips(self) -> str:
        return f"raw/yellow/{self.ym.label}/yellow_tripdata_{self.ym.label}.parquet"

    raw_zones = "raw/zones/taxi_zone_lookup.csv"

    @property
    def clean_trips(self) -> str:
        return f"clean/trips/{self.ym.label}"

    @property
    def quality_report(self) -> str:
        return f"quality/{self.ym.label}"

    @property
    def quarantine(self) -> str:
        return f"quarantine/{self.ym.label}"


@dataclass(frozen=True)
class Settings:
    mode: str = "local"
    data_dir: Path = PROJECT_ROOT / "data"
    gcp_project: str | None = None
    gcp_region: str = "us-central1"
    bucket: str | None = None
    raw_dataset: str = "nyc_taxi_raw"
    analytics_dataset: str = "nyc_taxi_analytics"
    spark_engine: str = "local"
    max_reject_rate: float = 0.10
    dataproc_subnet: str | None = None
    dataproc_service_account: str | None = None

    def __post_init__(self) -> None:
        if self.mode not in VALID_MODES:
            raise ValueError(f"PIPELINE_MODE must be one of {VALID_MODES}, got {self.mode!r}")
        if self.spark_engine not in VALID_ENGINES:
            raise ValueError(f"SPARK_ENGINE must be one of {VALID_ENGINES}, got {self.spark_engine!r}")
        if not 0 <= self.max_reject_rate <= 1:
            raise ValueError("MAX_REJECT_RATE must be between 0 and 1")
        if self.mode == "gcp":
            missing = [
                name
                for name, value in (("GCP_PROJECT_ID", self.gcp_project), ("GCS_BUCKET", self.bucket))
                if not value
            ]
            if missing:
                raise ValueError(f"gcp mode needs these environment variables: {', '.join(missing)}")
        if self.mode == "local" and self.spark_engine == "dataproc":
            raise ValueError("SPARK_ENGINE=dataproc needs PIPELINE_MODE=gcp")

    # ---- locations -------------------------------------------------------
    @property
    def local_lake(self) -> Path:
        """The lake in local mode; a local cache/staging mirror in gcp mode."""
        return self.data_dir / "lake"

    @property
    def duckdb_path(self) -> Path:
        return self.data_dir / "warehouse" / "nyc_taxi.duckdb"

    def local_path(self, key: str) -> Path:
        return self.local_lake / key

    def lake_uri(self, key: str) -> str:
        """Where a key lives in the lake of the current mode."""
        if self.mode == "gcp":
            return f"gs://{self.bucket}/{key}"
        return str(self.local_path(key))


def load_settings(**overrides: object) -> Settings:
    """Build settings from environment variables (see ``.env.example``)."""
    env = os.environ
    mode = env.get("PIPELINE_MODE", "local")
    values: dict[str, object] = {
        "mode": mode,
        "data_dir": Path(env.get("DATA_DIR", str(PROJECT_ROOT / "data"))),
        "gcp_project": env.get("GCP_PROJECT_ID") or None,
        "gcp_region": env.get("GCP_REGION", "us-central1"),
        "bucket": env.get("GCS_BUCKET") or None,
        "raw_dataset": env.get("BQ_RAW_DATASET", "nyc_taxi_raw"),
        "analytics_dataset": env.get("BQ_ANALYTICS_DATASET", "nyc_taxi_analytics"),
        "spark_engine": env.get("SPARK_ENGINE", "dataproc" if mode == "gcp" else "local"),
        "max_reject_rate": float(env.get("MAX_REJECT_RATE", "0.10")),
        "dataproc_subnet": env.get("DATAPROC_SUBNET") or None,
        "dataproc_service_account": env.get("DATAPROC_SERVICE_ACCOUNT") or None,
    }
    values.update({k: v for k, v in overrides.items() if v is not None})
    return Settings(**values)  # type: ignore[arg-type]
