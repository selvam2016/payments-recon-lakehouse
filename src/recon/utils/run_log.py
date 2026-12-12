"""ops.job_run: one row per task run, written whether the task succeeds or fails.

Grain: one row per job task attempt. It's the first place I look in the morning:
did every task run, how many rows came in and went out, and what failed.
"""

from collections.abc import Callable, Iterator
from contextlib import contextmanager
from datetime import UTC, date, datetime

from pyspark.sql import SparkSession

from recon.utils.config import table_name

JOB_RUN_SCHEMA = (
    "job STRING, task STRING, run_id STRING, run_date DATE, started_at TIMESTAMP, "
    "ended_at TIMESTAMP, rows_in BIGINT, rows_out BIGINT, rows_quarantined BIGINT, "
    "status STRING, error_class STRING, error_message STRING"
)


def write_job_run(spark: SparkSession, cfg: dict, row: dict) -> None:
    df = spark.createDataFrame([row], schema=JOB_RUN_SCHEMA)
    df.write.mode("append").saveAsTable(table_name(cfg, "ops", "job_run"))


@contextmanager
def track_run(
    spark: SparkSession,
    cfg: dict,
    job: str,
    task: str,
    run_id: str,
    run_date: date,
    write: Callable[[SparkSession, dict, dict], None] = write_job_run,
) -> Iterator[dict]:
    """Wrap a task: the body fills in the counts, the run log row is written on exit.

    On failure the row says FAILED with the exception class, then the exception
    is re-raised so the job still fails and the email still goes out.
    """
    counts = {"rows_in": None, "rows_out": None, "rows_quarantined": None}
    row = {"job": job, "task": task, "run_id": run_id, "run_date": run_date}
    started = datetime.now(UTC)
    try:
        yield counts
    except Exception as exc:
        write(
            spark,
            cfg,
            {
                **row,
                **counts,
                "started_at": started,
                "ended_at": datetime.now(UTC),
                "status": "FAILED",
                "error_class": type(exc).__name__,
                "error_message": str(exc)[:1000],
            },
        )
        raise
    write(
        spark,
        cfg,
        {
            **row,
            **counts,
            "started_at": started,
            "ended_at": datetime.now(UTC),
            "status": "SUCCESS",
            "error_class": None,
            "error_message": None,
        },
    )
