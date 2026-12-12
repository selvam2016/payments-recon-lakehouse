"""Bronze rules, the file contract with the generator, the run log and the job.

Auto Loader itself only runs on Databricks; the deployed job run is its test.
Everything around it is checked here.
"""

import re
from dataclasses import replace
from datetime import date
from pathlib import Path

import pytest
import yaml
from pyspark.sql import types as T

from generator.config import load_generator_config
from generator.run import MERCHANT_COLUMNS, SETTLEMENT_COLUMNS, generate, write_outputs
from generator.transactions import gateway_record
from generator.writers import LEDGER_SCHEMA
from recon.ingestion.bronze import (
    REASON,
    _input_rows,
    quarantine_view_sql,
    with_quarantine_reason,
)
from recon.ingestion.sources import SOURCES
from recon.utils.config import load_config
from recon.utils.run_log import JOB_RUN_SCHEMA, track_run

ROOT = Path(__file__).resolve().parents[2]


def _hint_columns(spec):
    # split on commas outside parentheses: DECIMAL(12,2) has one inside
    parts = re.split(r",(?![^()]*\))", spec.schema_hints)
    return [p.split()[0] for p in parts if p.strip()]


# --- the file contract: what the generator writes vs what bronze expects ---


def test_gateway_hints_cover_every_generator_field():
    ds = generate(replace(load_generator_config(), days=1, txns_per_day=50))
    fields = set(gateway_record(ds.days[0].txns[0])) - {"channel"}  # channel arrives on day 15
    assert set(_hint_columns(SOURCES["gateway"])) == fields


def test_csv_hints_match_generator_columns():
    assert _hint_columns(SOURCES["settlement"]) == SETTLEMENT_COLUMNS
    assert _hint_columns(SOURCES["merchants"]) == MERCHANT_COLUMNS


@pytest.mark.parametrize("name", sorted(SOURCES))
def test_required_columns_exist_in_the_source(name):
    spec = SOURCES[name]
    columns = LEDGER_SCHEMA.names if name == "ledger" else _hint_columns(spec)
    assert set(spec.required) <= set(columns)


def test_ids_and_codes_are_pinned_as_text():
    # inference would turn "0042" into 42 and "5411" into a number
    hints = {spec.name: spec.schema_hints for spec in SOURCES.values()}
    assert "card_last4 STRING" in hints["gateway"]
    assert "bank_account STRING" in hints["merchants"]
    assert "mcc STRING" in hints["merchants"]


# --- quarantine rules ---

GATEWAY = T.StructType(
    [
        T.StructField("txn_id", T.StringType()),
        T.StructField("merchant_id", T.StringType()),
        T.StructField("event_ts", T.StringType()),
        T.StructField("amount_minor", T.LongType()),
        T.StructField("_rescued_data", T.StringType()),
    ]
)


def test_gateway_rules(spark):
    rows = [
        ("T1", "M1", "2026-12-01T09:00:24+05:30", 42041, None),  # good
        (None, "M1", "2026-12-01T09:00:24+05:30", 100, None),  # no txn_id
        ("T3", "M1", "2026-12-01 25:61:00", 100, None),  # hour 25
        ("T4", "M1", "2026-12-01T09:00:24+05:30", None, '{"amount_minor":"4123O"}'),
    ]
    out = with_quarantine_reason(spark.createDataFrame(rows, GATEWAY), SOURCES["gateway"])
    reasons = {r["txn_id"]: r[REASON] for r in out.collect()}
    assert reasons == {
        "T1": None,
        None: "missing_txn_id",
        "T3": "bad_event_ts",
        "T4": "rescued_data,missing_amount_minor",
    }


def test_ledger_rejects_unknown_op(spark):
    schema = "Op STRING, commit_ts TIMESTAMP, entry_id STRING, txn_id STRING"
    rows = [("I", None, "E1", "T1"), ("X", None, "E2", "T2")]
    df = spark.createDataFrame(rows, schema).selectExpr(
        "Op", "current_timestamp() AS commit_ts", "entry_id", "txn_id"
    )
    out = {
        r["entry_id"]: r[REASON] for r in with_quarantine_reason(df, SOURCES["ledger"]).collect()
    }
    assert out == {"E1": None, "E2": "bad_Op"}


def test_generated_malformed_records_are_all_quarantined(spark, tmp_path):
    # Local stand-in for Auto Loader: read the generated gateway files with the
    # same types. A value that doesn't fit becomes null here (Auto Loader also
    # puts it in _rescued_data); either way the rules must catch it.
    cfg = replace(load_generator_config(), days=3, txns_per_day=1500, malformed_rate=0.01)
    ds = generate(cfg)
    write_outputs(ds, tmp_path)
    files = sorted(str(p) for p in (tmp_path / "landing" / "gateway").rglob("*.json"))
    df = spark.read.schema(SOURCES["gateway"].schema_hints).json(files)
    flagged = with_quarantine_reason(df, SOURCES["gateway"]).filter(f"{REASON} IS NOT NULL")
    expected = sum(len(d.malformed) for d in ds.days)
    assert expected > 0
    assert flagged.count() == expected


def test_quarantine_view_covers_the_given_sources():
    sql = quarantine_view_sql(load_config("dev"), ["gateway", "ledger"])
    assert sql.startswith("CREATE OR REPLACE VIEW payflow_dev.bronze.quarantine")
    assert "payflow_dev.bronze.gateway_raw" in sql and "payflow_dev.bronze.ledger_raw" in sql
    assert "settlement_raw" not in sql
    assert sql.count("UNION ALL") == 1


# --- run log ---


def test_run_log_records_success_and_failure():
    written = []

    def fake_write(spark, cfg, row):
        written.append(row)

    with track_run(None, {}, "bronze", "bronze_gateway", "1", date(2026, 12, 12), fake_write) as c:
        c.update(rows_in=10, rows_out=10, rows_quarantined=1)
    with (
        pytest.raises(ZeroDivisionError),
        track_run(None, {}, "bronze", "bronze_ledger", "1", date(2026, 12, 12), fake_write),
    ):
        1 / 0  # noqa: B018

    ok, failed = written
    assert ok["status"] == "SUCCESS" and ok["rows_out"] == 10
    assert failed["status"] == "FAILED" and failed["error_class"] == "ZeroDivisionError"
    columns = [c.split()[0] for c in JOB_RUN_SCHEMA.split(",")]
    assert set(ok) == set(failed) == set(columns)


def test_run_log_row_fits_the_schema(spark):
    rows = []
    with track_run(
        spark, {}, "bronze", "t", "1", date(2026, 12, 12), lambda s, c, r: rows.append(r)
    ):
        pass
    assert spark.createDataFrame(rows, JOB_RUN_SCHEMA).count() == 1


# --- the job definition ---


def _bronze_tasks():
    job = yaml.safe_load((ROOT / "resources" / "bronze_job.yml").read_text(encoding="utf-8"))
    return job["resources"]["jobs"]["bronze_job"]["tasks"]


def test_one_bronze_task_per_source_then_quarantine():
    tasks = {t["task_key"]: t for t in _bronze_tasks()}
    assert set(tasks) == {f"bronze_{s}" for s in SOURCES} | {"bronze_quarantine"}
    deps = {d["task_key"] for d in tasks["bronze_quarantine"]["depends_on"]}
    assert deps == {f"bronze_{s}" for s in SOURCES}
    # Free Edition runs at most 5 tasks at once; the source tasks run together
    assert len(SOURCES) <= 5


def test_bronze_tasks_point_at_real_files_and_pass_the_source():
    for t in _bronze_tasks():
        task = t["spark_python_task"]
        assert (ROOT / "resources" / task["python_file"]).resolve().exists()
        params = task["parameters"]
        assert params[params.index("--env") + 1] == "${bundle.target}"
        if t["task_key"] != "bronze_quarantine":
            assert params[params.index("--source") + 1] == t["task_key"].removeprefix("bronze_")
            assert t["max_retries"] >= 1  # needed for the schema-change restart


def test_input_rows_handles_every_progress_shape():
    # serverless returned {"numInputRows": None} and the first job run crashed on it
    class Progress:
        numInputRows = 7  # noqa: N815 (Spark's own field name)

    assert _input_rows({"numInputRows": 12}) == 12
    assert _input_rows({"numInputRows": None}) == 0
    assert _input_rows({}) == 0
    assert _input_rows(Progress()) == 7
