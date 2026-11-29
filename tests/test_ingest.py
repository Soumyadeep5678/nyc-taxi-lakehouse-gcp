import io

import pytest

from taxi_pipeline import ingest
from taxi_pipeline.config import Settings, YearMonth


class FakeResponse:
    def __init__(self, status_code: int, body: bytes = b""):
        self.status_code = status_code
        self._body = body

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def raise_for_status(self):
        if self.status_code >= 400:
            raise RuntimeError(f"HTTP {self.status_code}")

    def iter_content(self, chunk_size):
        stream = io.BytesIO(self._body)
        while chunk := stream.read(chunk_size):
            yield chunk


class FakeSession:
    def __init__(self, responses: dict[str, FakeResponse]):
        self.responses = responses
        self.calls: list[str] = []

    def get(self, url, stream, timeout):
        self.calls.append(url)
        return self.responses[url]


def test_trips_url():
    assert ingest.trips_url(YearMonth(2024, 3)) == (
        "https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2024-03.parquet"
    )


def test_download_is_atomic_and_idempotent(tmp_path):
    url = "https://example.com/file.parquet"
    session = FakeSession({url: FakeResponse(200, b"PAR1" + b"x" * 100)})
    dest = tmp_path / "raw" / "file.parquet"

    ingest.download(url, dest, session=session)
    assert dest.read_bytes().startswith(b"PAR1")
    assert not (tmp_path / "raw" / "file.parquet.part").exists()

    ingest.download(url, dest, session=session)  # second call: no new request
    assert session.calls == [url]


def test_unpublished_month_gives_a_clear_error(tmp_path):
    url = "https://example.com/future.parquet"
    session = FakeSession({url: FakeResponse(403)})
    with pytest.raises(ingest.DataNotPublishedError):
        ingest.download(url, tmp_path / "future.parquet", session=session)


def test_non_parquet_response_is_rejected(tmp_path):
    url = "https://example.com/error.parquet"
    session = FakeSession({url: FakeResponse(200, b"<html>error</html>")})
    dest = tmp_path / "error.parquet"
    with pytest.raises(ValueError, match="Parquet"):
        ingest.download(url, dest, session=session)
    assert not dest.exists()


def test_ingest_month_local_mode(tmp_path):
    ym = YearMonth(2024, 1)
    session = FakeSession(
        {
            ingest.trips_url(ym): FakeResponse(200, b"PAR1data"),
            ingest.ZONES_URL: FakeResponse(200, b"LocationID,Borough\n1,EWR\n"),
        }
    )
    landed = ingest.ingest_month(Settings(data_dir=tmp_path), ym, session=session)
    assert len(landed) == 2
    assert (tmp_path / "lake/raw/yellow/2024-01/yellow_tripdata_2024-01.parquet").exists()
    assert (tmp_path / "lake/raw/zones/taxi_zone_lookup.csv").exists()
