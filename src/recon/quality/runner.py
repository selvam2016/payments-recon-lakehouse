"""Run the dq.yml checks for one as-of date and log every result in ops.dq_result.

All results are written first, then the task fails if a critical check failed.
That way the table always says which checks broke, even on the day the job
goes red.
"""

import re
from datetime import UTC, date, datetime, timedelta

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from recon.quality.checks import (
    Check,
    accepted_values_failures,
    not_null_failures,
    render,
    unique_failures,
    volume_change,
)
from recon.reconcile.classify import recon_window
from recon.reconcile.gold import DDL_COLUMNS
from recon.utils.config import table_name

SAMPLE_SIZE = 5

DQ_RESULT_DDL = """
    run_id STRING NOT NULL, as_of_date DATE NOT NULL, run_date DATE,
    check_name STRING NOT NULL, check_type STRING, table_name STRING, severity STRING,
    status STRING COMMENT 'passed, failed or error (the check itself could not run)',
    failing_rows BIGINT, observed BIGINT COMMENT 'row_count_change: the count checked',
    expected STRING, sample STRING COMMENT 'up to 5 failing keys',
    error_message STRING, checked_at TIMESTAMP"""
DQ_RESULT_GRAIN = "one row per check per job run per as_of_date"


class DataQualityError(Exception):
    """A critical check failed. The message lists them; details are in ops.dq_result."""


# every table a check may name; render() refuses anything else
_KNOWN_TABLES = {
    "bronze": ("gateway_raw", "settlement_raw", "merchants_raw", "ledger_raw", "quarantine"),
    "silver": ("transactions", "settlement", "ledger", "dim_merchant"),
    "gold": (
        "dim_date",
        "dim_merchant",
        "dim_break_type",
        "fact_transaction",
        "fact_settlement",
        "fact_recon_result",
        "recon_latest",
        "recon_published",
    ),
}


def _tables(cfg: dict) -> dict[str, str]:
    return {
        f"{layer}.{t}": table_name(cfg, layer, t)
        for layer in cfg["schemas"]
        for t in _KNOWN_TABLES.get(layer, ())
    }


def run_dates(cfg: dict, as_of: date, run_date: date) -> dict[str, str]:
    first, last = recon_window(as_of, int(cfg["recon"]["settlement_grace_days"]))
    return {
        "as_of": as_of.isoformat(),
        "window_start": first.isoformat(),
        "window_end": last.isoformat(),
        "run_date": run_date.isoformat(),
    }


def _source(spark: SparkSession, check: Check, tables: dict, dates: dict) -> DataFrame:
    df = spark.table(tables[check.table])
    if check.where:
        df = df.filter(render(check.where, tables, dates))
    return df


def evaluate(
    spark: SparkSession, check: Check, tables: dict[str, str], dates: dict[str, str]
) -> dict:
    """failing_rows, observed, expected and sample for one check."""
    observed, expected = None, None
    if check.type == "sql":
        failing = spark.sql(render(check.sql, tables, dates))
        sample_col = failing.columns[0]
    elif check.type == "row_count_change":
        df = spark.table(tables[check.table])
        day = date.fromisoformat(dates["as_of"]) - timedelta(days=1)
        start = day - timedelta(days=check.lookback_days)
        counts = {
            r[0]: r[1]
            for r in df.filter(F.col(check.date_column).between(start, day))
            .groupBy(check.date_column)
            .count()
            .collect()
        }
        observed = counts.get(day, 0)
        history = [counts.get(start + timedelta(days=i), 0) for i in range(check.lookback_days)]
        failed, expected = volume_change(observed, history, check.max_change)
        return {"failing_rows": int(failed), "observed": observed, "expected": expected,
                "sample": None}  # fmt: skip
    else:
        df = _source(spark, check, tables, dates)
        if check.type == "not_null":
            failing = not_null_failures(df, check.columns)
        elif check.type == "unique":
            failing = unique_failures(df, check.columns)
        else:
            allowed = list(check.values)
            if check.values_from:
                ref, col = check.values_from.rsplit(".", 1)
                allowed += [r[0] for r in spark.table(tables[ref]).select(col).collect()]
            failing = accepted_values_failures(df, check.column, allowed)
            expected = ", ".join(sorted(map(str, allowed)))
        sample_col = check.sample_column
        if check.type == "unique":
            # the sample shows the whole repeated key, e.g. 2026-12-12|TXN-...
            cols = [F.col(c).cast("string") for c in check.columns]
            failing = failing.withColumn("_key", F.concat_ws("|", *cols))
            sample_col = "_key"
    n = failing.count()
    sample = None
    if n:
        keys = failing.select(F.col(sample_col).cast("string")).limit(SAMPLE_SIZE).collect()
        sample = ", ".join(str(r[0]) for r in keys)
    return {"failing_rows": n, "observed": observed, "expected": expected, "sample": sample}


def run_checks(
    spark: SparkSession,
    cfg: dict,
    checks: list[Check],
    as_of: date,
    run_date: date,
    run_id: str,
) -> list[dict]:
    """Every check, one result each. A check that crashes is an "error" result,
    not a crashed task, so the other checks still run and get logged."""
    tables, dates = _tables(cfg), run_dates(cfg, as_of, run_date)
    results = []
    for check in checks:
        row = {
            "run_id": run_id,
            "as_of_date": as_of,
            "run_date": run_date,
            "check_name": check.name,
            "check_type": check.type,
            "table_name": check.table,
            "severity": check.severity,
            "failing_rows": None,
            "observed": None,
            "expected": None,
            "sample": None,
            "error_message": None,
        }
        try:
            row.update(evaluate(spark, check, tables, dates))
            row["status"] = "failed" if row["failing_rows"] else "passed"
        except Exception as exc:  # noqa: BLE001 - logged as an error result
            row["status"] = "error"
            row["error_message"] = f"{type(exc).__name__}: {exc}"[:1000]
        row["checked_at"] = datetime.now(UTC)
        results.append(row)
    return results


def write_results(spark: SparkSession, cfg: dict, results: list[dict]) -> None:
    """Replace this run's rows for this as-of date: a task retry (same run_id)
    overwrites its first attempt instead of logging every check twice."""
    target = table_name(cfg, "ops", "dq_result")
    spark.sql(
        f"CREATE TABLE IF NOT EXISTS {target} ({DQ_RESULT_DDL}) USING DELTA "
        f"COMMENT 'Grain: {DQ_RESULT_GRAIN}'"
    )
    if not results:
        return
    run_id, as_of = results[0]["run_id"], results[0]["as_of_date"]
    schema = DQ_RESULT_DDL.replace(" NOT NULL", "")
    df = spark.createDataFrame(results, schema=_plain_schema(schema))
    df.write.format("delta").mode("overwrite").option(
        "replaceWhere", f"run_id = '{run_id}' AND as_of_date = DATE'{as_of}'"
    ).saveAsTable(target)


def _plain_schema(ddl: str) -> str:
    """The DDL without COMMENT clauses, for createDataFrame."""
    return re.sub(r"\s+COMMENT '[^']*'", "", ddl)


def critical_failures(results: list[dict]) -> list[dict]:
    return [r for r in results if r["severity"] == "critical" and r["status"] != "passed"]


def raise_on_critical(results: list[dict]) -> None:
    bad = critical_failures(results)
    if bad:
        names = ", ".join(f"{r['check_name']} ({r['status']}, {r['failing_rows']})" for r in bad)
        raise DataQualityError(f"{len(bad)} critical check(s) failed: {names}")


PUBLISHED_GRAIN = (
    "Grain: one row per transaction, latest outcome up to the last as-of date that passed DQ"
)


def published_view_sql(cfg: dict) -> str:
    """gold.recon_published: what the dashboard reads, only up to the last as-of
    date whose checks passed.

    A recon run writes its results before dq_check looks at them, so on a red day
    recon_latest already holds numbers nobody has vouched for. This view stops at
    published_through: the latest as-of date whose most recent DQ run had no
    critical failure. A passing run vouches for everything up to its date (the
    uniqueness check covers the whole table), so a later failed day keeps the
    dashboard on the last good one until it's fixed and rerun.
    """
    cols = ", ".join(DDL_COLUMNS["fact_recon_result"])
    return f"""
        CREATE OR REPLACE VIEW {table_name(cfg, "gold", "recon_published")}
        COMMENT '{PUBLISHED_GRAIN}'
        AS WITH runs AS (
            SELECT as_of_date, run_id, max(checked_at) AS checked_at,
                   sum(CASE WHEN severity = 'critical' AND status <> 'passed' THEN 1 ELSE 0 END)
                       AS critical_failures
            FROM {table_name(cfg, "ops", "dq_result")}
            GROUP BY as_of_date, run_id
        ), latest AS (
            SELECT as_of_date, critical_failures,
                   row_number() OVER (PARTITION BY as_of_date ORDER BY checked_at DESC) AS rn
            FROM runs
        ), cutoff AS (
            SELECT max(as_of_date) AS published_through
            FROM latest WHERE rn = 1 AND critical_failures = 0
        )
        SELECT {cols}, published_through FROM (
            SELECT f.*, c.published_through,
                   row_number() OVER (PARTITION BY f.txn_id ORDER BY f.as_of_date DESC) AS rn
            FROM {table_name(cfg, "gold", "fact_recon_result")} f
            JOIN cutoff c ON f.as_of_date <= c.published_through
        ) WHERE rn = 1"""
