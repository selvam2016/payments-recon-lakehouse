import os
import sys

import pytest
from pyspark.sql import SparkSession

# Delta tables need to write files, and local Spark on Windows can't write without
# Hadoop's winutils.exe. So MERGE tests run where Spark can write: the Linux CI
# runner. On my laptop they're skipped; the DataFrame logic is tested either way.
DELTA = sys.platform != "win32"


@pytest.fixture(scope="session")
def spark(tmp_path_factory):
    # Point Spark workers at the venv Python. Without this, on Windows Spark
    # falls back to whatever "python" is on PATH and the versions don't match.
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

    # One session for the whole test run: starting a JVM per test is slow.
    # 1 shuffle partition because test data is tiny; UTC so timestamp tests
    # don't depend on the laptop's timezone.
    builder = (
        SparkSession.builder.master("local[1]")
        .appName("recon-tests")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
    )
    if DELTA:
        from delta import configure_spark_with_delta_pip

        builder = configure_spark_with_delta_pip(
            builder.config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
            .config(
                "spark.sql.catalog.spark_catalog",
                "org.apache.spark.sql.delta.catalog.DeltaCatalog",
            )
            .config("spark.sql.warehouse.dir", str(tmp_path_factory.mktemp("warehouse")))
        )
    session = builder.getOrCreate()
    yield session
    session.stop()


@pytest.fixture
def delta_spark(spark):
    if not DELTA:
        pytest.skip("Delta tests need a filesystem Spark can write to (they run in CI)")
    return spark
