import os
import shutil
import subprocess
import time

import pytest

# PySpark converts Python datetimes using the process time zone. Pin it to UTC (like the
# Spark session) so test timestamps mean the same thing on every laptop and in CI.
os.environ["TZ"] = "UTC"
time.tzset()


def _java_works() -> bool:
    if not shutil.which("java"):
        return False
    try:  # macOS ships a /usr/bin/java stub that fails when no JDK is installed
        return subprocess.run(["java", "-version"], capture_output=True, timeout=20).returncode == 0
    except (OSError, subprocess.TimeoutExpired):
        return False


JAVA_OK = _java_works()


@pytest.fixture(scope="session")
def spark():
    if not JAVA_OK:
        pytest.skip("Java 17 is not installed: Spark tests run in CI")
    pyspark_sql = pytest.importorskip("pyspark.sql")
    session = (
        pyspark_sql.SparkSession.builder.master("local[2]")
        .appName("tests")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    yield session
    session.stop()
