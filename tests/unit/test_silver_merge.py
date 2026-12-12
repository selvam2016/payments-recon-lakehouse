"""Silver MERGEs against real Delta tables: generated data in, ground truth out,
then rerun, replay and late-arrival checks. Needs Delta, so these run in CI."""

import shutil
import sys
from dataclasses import replace
from datetime import date, datetime
from decimal import Decimal

import pytest
from pyspark.sql import functions as F

from generator.config import load_generator_config
from generator.run import generate, write_outputs
from recon.ingestion.autoloader import add_ingest_metadata
from recon.ingestion.bronze import with_quarantine_reason
from recon.ingestion.sources import SOURCES
from recon.transforms.silver import (
    SILVER,
    create_table_sql,
    merge_dim_merchant,
    merge_ledger,
    merge_transactions,
    run_table,
)
from recon.utils.config import table_name

pytestmark = pytest.mark.skipif(
    sys.platform == "win32", reason="Delta needs winutils.exe on Windows; runs in CI"
)


def _cfg(tmp, prefix):
    schemas = {layer: f"{prefix}_{layer}" for layer in ("bronze", "silver", "ops")}
    return {
        "catalog": "spark_catalog",
        "schemas": schemas,
        "storage": {"checkpoint_volume": str(tmp / "checkpoints")},
    }


def _schemas(spark, cfg):
    for schema in cfg["schemas"].values():
        spark.sql(f"CREATE DATABASE IF NOT EXISTS {schema}")


def load_bronze(spark, cfg, landing):
    """Bronze as the bronze job builds it, but with a batch read: the same columns,
    ingest metadata and quarantine reasons, without Auto Loader."""
    for spec in SOURCES.values():
        files = sorted(str(p) for p in (landing / spec.name).rglob("*") if p.is_file())
        reader = spark.read.format(spec.file_format).options(**spec.reader_options)
        if spec.schema_hints:
            reader = reader.schema(spec.schema_hints)
        df = with_quarantine_reason(add_ingest_metadata(reader.load(files), "bronze-run"), spec)
        df.write.format("delta").mode("append").saveAsTable(table_name(cfg, "bronze", spec.table))


def snapshot(spark, cfg):
    """Every silver table's rows, without the audit columns a no-op could not touch."""
    return {
        name: sorted(
            tuple(r)
            for r in spark.table(table_name(cfg, "silver", name)).drop("_updated_at").collect()
        )  # fmt: skip
        for name in SILVER
    }


@pytest.fixture(scope="module")
def built(spark, tmp_path_factory):
    tmp = tmp_path_factory.mktemp("silver")
    gen = replace(
        load_generator_config(),
        days=5,
        txns_per_day=300,
        merchant_changes_per_week=14,
        ledger_double_bookings=6,
    )
    ds = generate(gen)
    write_outputs(ds, tmp / "out")
    cfg = _cfg(tmp, "e2e")
    _schemas(spark, cfg)
    load_bronze(spark, cfg, tmp / "out" / "landing")
    counts = {name: run_table(spark, cfg, name, "run-1") for name in SILVER}
    return cfg, ds, counts


def test_ledger_matches_the_ground_truth(spark, built):
    cfg, ds, _ = built
    expected = {
        r["entry_id"]: (r["txn_id"], r["amount_inr"], r["status"]) for r in ds.ledger.final_rows
    }
    live = spark.table(table_name(cfg, "silver", "ledger")).filter("NOT is_deleted")
    got = {r.entry_id: (r.txn_id, r.amount_inr, r.status) for r in live.collect()}
    assert got == expected


def test_one_row_per_transaction_and_resends_counted(spark, built):
    cfg, ds, _ = built
    txns = [t for d in ds.days for t in d.txns]
    rows = spark.table(table_name(cfg, "silver", "transactions")).collect()
    assert {r.txn_id for r in rows} == {t.txn_id for t in txns}  # broken records left out
    resent = {r.txn_id for r in rows if r.received_count > 1}
    assert resent == {t.txn_id for t in txns if t.problem == "duplicate"}
    assert resent


def test_every_settlement_line_once(spark, built):
    cfg, ds, _ = built
    lines = sum(len(d.settlement_rows) for d in ds.days)
    table = spark.table(table_name(cfg, "silver", "settlement"))
    assert table.count() == table.select("settlement_id").distinct().count() == lines


def test_dim_merchant_has_a_version_per_change(spark, built):
    cfg, ds, _ = built
    changes = [c for d in ds.days for c in d.merchant_changes]
    assert changes
    dim = spark.table(table_name(cfg, "silver", "dim_merchant")).collect()
    assert len(dim) == ds.cfg.merchants + len(changes)
    current = [r.merchant_id for r in dim if r.is_current]
    assert len(current) == len(set(current)) == ds.cfg.merchants
    for c in changes:
        versions = {(r.valid_from, r.valid_to): r for r in dim if r.merchant_id == c.merchant_id}
        closed = [r for (_, to), r in versions.items() if to == c.change_date]
        opened = [r for (frm, _), r in versions.items() if frm == c.change_date]
        assert len(closed) == len(opened) == 1
        assert getattr(closed[0], c.attribute) == c.old_value
        assert getattr(opened[0], c.attribute) == c.new_value


def test_run_log_counts(built):
    _, ds, counts = built
    assert counts["settlement"]["rows_out"] == sum(len(d.settlement_rows) for d in ds.days)
    assert all(c["rows_in"] > 0 and c["rows_out"] > 0 for c in counts.values())


def test_rerun_changes_nothing(spark, built):
    cfg, _, _ = built
    before = snapshot(spark, cfg)
    for name in SILVER:
        assert run_table(spark, cfg, name, "run-2")["rows_out"] == 0
    assert snapshot(spark, cfg) == before


def test_replay_after_losing_the_checkpoints_changes_nothing(spark, built):
    # every bronze row goes through the MERGEs a second time; the conditions
    # (newer commit_ts, newer load, changed hash, changed count) must reject them all
    cfg, _, _ = built
    before = snapshot(spark, cfg)
    shutil.rmtree(cfg["storage"]["checkpoint_volume"])
    for name in SILVER:
        assert run_table(spark, cfg, name, "run-3")["rows_out"] == 0, name
    assert snapshot(spark, cfg) == before


# --- late and out-of-order arrivals, one MERGE at a time ---------------------------

LEDGER = (
    "Op STRING, commit_ts TIMESTAMP, entry_id STRING, txn_id STRING, merchant_id STRING, "
    "amount_inr DECIMAL(12,2), original_amount DECIMAL(12,2), original_currency STRING, "
    "status STRING, booked_at TIMESTAMP, updated_at TIMESTAMP, _source_file STRING, "
    "_ingested_at TIMESTAMP, _quarantine_reason STRING"
)


@pytest.fixture
def small(spark, tmp_path, request):
    cfg = _cfg(tmp_path, f"t{abs(hash(request.node.name)) % 10**8}")
    _schemas(spark, cfg)
    return cfg


def test_older_ledger_change_cannot_override_or_revive(spark, small):
    target = table_name(small, "silver", "ledger")
    spark.sql(create_table_sql(target, "ledger"))

    def change(op, hour, amount, file):
        ts = datetime(2026, 12, 2, hour)
        row = (op, ts, "LE-1", "TXN-1", "M0001", Decimal(amount), Decimal(amount), "INR",
               "BOOKED", ts, ts, file, datetime(2026, 12, 3), None)  # fmt: skip
        merge_ledger(spark.createDataFrame([row], LEDGER), target, "", "r")

    change("I", 1, "100.00", "a")
    change("D", 3, "100.00", "b")
    change("U", 2, "200.00", "c")  # older than the delete, arrives after it
    change("I", 1, "100.00", "a")  # replay of the first file
    rows = spark.table(target).collect()
    assert len(rows) == 1
    assert rows[0].is_deleted is True
    assert rows[0].amount_inr == Decimal("100.00")


def test_resend_in_a_later_batch_updates_the_count(spark, small):
    spec = SOURCES["gateway"]
    bronze = table_name(small, "bronze", spec.table)
    target = table_name(small, "silver", "transactions")
    spark.sql(create_table_sql(target, "transactions"))

    def land(file, day):
        rec = ("TXN-42", "M0011", "2026-12-01T03:10:00+05:30", 338559, "INR", "VISA", "1111",
               "AAAAAA", "AUTHORIZED", file, datetime(2026, 12, day), None)  # fmt: skip
        schema = spec.schema_hints + ", _source_file STRING, _ingested_at TIMESTAMP, "
        df = spark.createDataFrame([rec], schema + "_quarantine_reason STRING")
        df.write.format("delta").mode("append").saveAsTable(bronze)
        merge_transactions(df, target, bronze, "r")

    land("gateway_2026-12-01_03.json", 2)
    land("gateway_2026-12-01_04.json", 3)
    rows = spark.table(target).collect()
    assert len(rows) == 1
    assert rows[0].received_count == 2
    assert rows[0]._source_file.endswith("_03.json")


MERCHANTS = (
    "merchant_id STRING, merchant_name STRING, mcc STRING, city STRING, bank_account STRING, "
    "ifsc STRING, _source_file STRING, _ingested_at TIMESTAMP, _quarantine_reason STRING"
)


def test_scd2_closes_and_opens_and_ignores_an_old_snapshot(spark, small):
    target = table_name(small, "silver", "dim_merchant")
    spark.sql(create_table_sql(target, "dim_merchant"))

    def snap(day, account):
        file = f"merchants/merchants_2026-12-{day:02d}.csv"
        row = ("M0118", "Dar-Shanker", "5411", "Pune", account, "HDFC0001", file,
               datetime(2026, 12, 13), None)  # fmt: skip
        merge_dim_merchant(spark.createDataFrame([row], MERCHANTS), target, "", "r")

    snap(3, "655340659540")
    snap(4, "994643928442")  # bank account changes on 4 Dec
    snap(3, "655340659540")  # 3 Dec file loaded again
    snap(5, "994643928442")  # no change
    rows = sorted(spark.table(target).collect(), key=lambda r: r.valid_from)
    assert [(r.bank_account, r.valid_from, r.valid_to, r.is_current) for r in rows] == [
        ("655340659540", date(2026, 12, 3), date(2026, 12, 4), False),
        ("994643928442", date(2026, 12, 4), date(9999, 12, 31), True),
    ]
    assert rows[0].merchant_sk != rows[1].merchant_sk


def test_tables_say_their_grain(spark, small):
    for name in SILVER:
        target = table_name(small, "silver", name)
        spark.sql(create_table_sql(target, name))
        comment = spark.sql(f"DESCRIBE TABLE EXTENDED {target}").filter(
            F.col("col_name") == "Comment"
        )
        assert comment.first().data_type.startswith("Grain:")
