"""Download NYC TLC files and land them in the lake (local folder or GCS bucket)."""

from __future__ import annotations

import logging
from pathlib import Path

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from taxi_pipeline import gcs
from taxi_pipeline.config import LakeLayout, Settings, YearMonth

log = logging.getLogger(__name__)

TLC_BASE_URL = "https://d37ci6vzurychx.cloudfront.net"
ZONES_URL = f"{TLC_BASE_URL}/misc/taxi_zone_lookup.csv"
PARQUET_MAGIC = b"PAR1"


class DataNotPublishedError(RuntimeError):
    """TLC has not released this month yet (they publish with about a 2-month delay)."""


def trips_url(ym: YearMonth, taxi: str = "yellow") -> str:
    return f"{TLC_BASE_URL}/trip-data/{taxi}_tripdata_{ym.label}.parquet"


def _session() -> requests.Session:
    retry = Retry(total=4, backoff_factor=2, status_forcelist=(429, 500, 502, 503, 504))
    session = requests.Session()
    session.mount("https://", HTTPAdapter(max_retries=retry))
    session.headers["User-Agent"] = "nyc-taxi-lakehouse-gcp/0.1 (portfolio project)"
    return session


def download(url: str, dest: Path, session: requests.Session | None = None) -> Path:
    """Download ``url`` to ``dest`` atomically. Skips the download if ``dest`` exists.

    The file is written to ``dest.part`` and renamed only when complete, so an
    interrupted download never leaves a half-written file that looks finished.
    """
    if dest.exists() and dest.stat().st_size > 0:
        log.info("Already downloaded: %s", dest)
        return dest

    dest.parent.mkdir(parents=True, exist_ok=True)
    tmp = dest.with_name(dest.name + ".part")
    session = session or _session()
    log.info("Downloading %s", url)
    with session.get(url, stream=True, timeout=60) as response:
        if response.status_code in (403, 404):
            raise DataNotPublishedError(f"{url} returned {response.status_code}: not published yet?")
        response.raise_for_status()
        with tmp.open("wb") as fh:
            for chunk in response.iter_content(chunk_size=1 << 20):
                fh.write(chunk)

    if dest.suffix == ".parquet":
        with tmp.open("rb") as fh:
            if fh.read(4) != PARQUET_MAGIC:
                tmp.unlink()
                raise ValueError(f"{url} did not return a Parquet file")
    tmp.replace(dest)
    log.info("Saved %s (%.1f MB)", dest, dest.stat().st_size / 1e6)
    return dest


def ingest_month(settings: Settings, ym: YearMonth, session: requests.Session | None = None) -> dict:
    """Land the trips file for ``ym`` and the zone lookup in the lake.

    In local mode the files go straight to ``data/lake``. In gcp mode they are first
    cached there, then uploaded to the bucket (skipped if already uploaded).
    """
    layout = LakeLayout(ym)
    landed = {}
    for key, url in ((layout.raw_trips, trips_url(ym)), (layout.raw_zones, ZONES_URL)):
        local = download(url, settings.local_path(key), session=session)
        if settings.mode == "gcp":
            gcs.upload_file(local, settings.lake_uri(key))
        landed[key] = settings.lake_uri(key)
    return landed
