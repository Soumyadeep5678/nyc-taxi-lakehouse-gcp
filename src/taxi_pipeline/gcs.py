"""Small Cloud Storage helpers. google-cloud-storage is imported lazily so that
local mode works without Google libraries or credentials."""

from __future__ import annotations

import logging
from pathlib import Path

log = logging.getLogger(__name__)

# Spark writes these marker/checksum files next to the data; we never upload them.
_SKIP_SUFFIXES = (".crc",)
_SKIP_NAMES = ("_SUCCESS",)


def split_uri(uri: str) -> tuple[str, str]:
    """``gs://bucket/a/b`` -> ``("bucket", "a/b")``."""
    if not uri.startswith("gs://"):
        raise ValueError(f"not a gs:// URI: {uri}")
    bucket, _, key = uri[len("gs://") :].partition("/")
    if not bucket:
        raise ValueError(f"no bucket in URI: {uri}")
    return bucket, key


def _client():
    from google.cloud import storage

    return storage.Client()


def upload_file(local: Path, uri: str, client=None) -> None:
    """Upload one file; skipped when a blob of the same size is already there."""
    client = client or _client()
    bucket_name, key = split_uri(uri)
    existing = client.bucket(bucket_name).get_blob(key)  # None if missing
    if existing is not None and existing.size == local.stat().st_size:
        log.info("Already in GCS: %s", uri)
        return
    blob = client.bucket(bucket_name).blob(key)
    log.info("Uploading %s -> %s", local, uri)
    blob.upload_from_filename(str(local))


def replace_prefix(local_dir: Path, uri_prefix: str, client=None) -> int:
    """Make ``uri_prefix`` an exact copy of ``local_dir`` (deletes old blobs first)."""
    client = client or _client()
    bucket_name, prefix = split_uri(uri_prefix.rstrip("/"))
    bucket = client.bucket(bucket_name)
    for blob in client.list_blobs(bucket_name, prefix=prefix + "/"):
        blob.delete()

    uploaded = 0
    for path in sorted(local_dir.rglob("*")):
        if path.is_dir() or path.name in _SKIP_NAMES or path.name.endswith(_SKIP_SUFFIXES):
            continue
        key = f"{prefix}/{path.relative_to(local_dir).as_posix()}"
        bucket.blob(key).upload_from_filename(str(path))
        uploaded += 1
    log.info("Uploaded %d files to %s", uploaded, uri_prefix)
    return uploaded


def read_first_text(uri_prefix: str, name_contains: str = "part-", client=None) -> str:
    """Return the text of the first data file under a prefix (e.g. a Spark text output)."""
    client = client or _client()
    bucket_name, prefix = split_uri(uri_prefix.rstrip("/"))
    for blob in client.list_blobs(bucket_name, prefix=prefix + "/"):
        name = blob.name.rsplit("/", 1)[-1]
        if name_contains in name and not name.endswith(_SKIP_SUFFIXES):
            return blob.download_as_text()
    raise FileNotFoundError(f"no {name_contains}* file under {uri_prefix}")
