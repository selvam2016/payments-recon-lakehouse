import os
import sys

import pytest
from pyspark.sql import SparkSession


@pytest.fixture(scope="session")
def spark():
    # Point Spark workers at the venv Python. Without this, on Windows Spark
    # falls back to whatever "python" is on PATH and the versions don't match.
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

    # One session for the whole test run: starting a JVM per test is slow.
    # 1 shuffle partition because test data is tiny; UTC so timestamp tests
    # don't depend on the laptop's timezone.
    session = (
        SparkSession.builder.master("local[1]")
        .appName("recon-tests")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    yield session
    session.stop()
