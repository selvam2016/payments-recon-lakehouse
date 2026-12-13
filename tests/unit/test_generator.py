"""Generator tests: the data has to be repeatable, hit the configured rates, and
agree with its own ground truth, or scoring the recon against it means nothing."""

import csv
import hashlib
import json
import math
from collections import Counter
from dataclasses import replace
from datetime import date, timedelta
from decimal import Decimal

import pyarrow.parquet as pq
import pytest

from generator.config import load_generator_config
from generator.run import (
    LEDGER_FULL_LOAD,
    generate,
    ground_truth_rows,
    planned_files,
    write_outputs,
)


@pytest.fixture(scope="module")
def small_cfg():
    # small but with a late file, a schema change and merchant changes inside the window
    return replace(
        load_generator_config(),
        days=6,
        txns_per_day=300,
        schema_change_day=4,
        late_file_rate=0.5,
        merchant_changes_per_week=14,
    )


@pytest.fixture(scope="module")
def small(small_cfg):
    return generate(small_cfg)


def _hashes(root):
    return {
        p.relative_to(root).as_posix(): hashlib.sha256(p.read_bytes()).hexdigest()
        for p in sorted(root.rglob("*"))
        if p.is_file()
    }


def _all_gateway(ds):
    return [r for d in ds.days for h in range(24) for r in d.gateway_by_hour[h]]


def test_same_seed_gives_byte_identical_files(small_cfg, tmp_path):
    write_outputs(generate(small_cfg), tmp_path / "a")
    write_outputs(generate(small_cfg), tmp_path / "b")
    a, b = _hashes(tmp_path / "a"), _hashes(tmp_path / "b")
    assert a == b
    assert len(a) > 50


def test_different_seed_gives_different_data(small_cfg):
    one = _all_gateway(generate(small_cfg))
    other = _all_gateway(generate(replace(small_cfg, seed=small_cfg.seed + 1)))
    assert one != other


def test_a_day_does_not_depend_on_how_many_days_are_generated(small_cfg):
    # day 1 from a 1-day run must equal day 1 from the 6-day run
    short = generate(replace(small_cfg, days=1)).days[0]
    long = generate(small_cfg).days[0]
    assert short.gateway_by_hour == long.gateway_by_hour


def test_problem_rates_land_near_target():
    cfg = replace(load_generator_config(), days=7, txns_per_day=6000)
    txns = [t for d in generate(cfg).days for t in d.txns]
    n = len(txns)
    counts = Counter(t.problem for t in txns)
    for problem, target in cfg.problem_rates.items():
        # 4 standard deviations of a binomial: catches a wrong rate, not noise
        allowed = 4 * math.sqrt(target * (1 - target) / n)
        assert abs(counts[problem] / n - target) <= allowed, problem


def test_every_transaction_has_exactly_one_expected_outcome(small):
    truth = [r for r in ground_truth_rows(small) if r["injected_problem"] != "malformed_row"]
    ids = [r["txn_id"] for r in truth]
    assert len(ids) == len(set(ids))
    gateway_ids = {r["txn_id"] for r in _all_gateway(small) if "txn_id" in r}
    assert {i for i in gateway_ids if i.startswith("TXN-")} == set(ids)
    allowed = {
        "matched",
        "late_settled",
        "duplicate",
        "amount_mismatch",
        "missing_in_settlement",
        "missing_in_ledger",
    }
    assert {r["expected_outcome"] for r in truth} <= allowed


def test_sources_agree_with_the_injected_problem(small):
    for d in small.days:
        gateway = Counter(r.get("txn_id") for h in range(24) for r in d.gateway_by_hour[h])
        settled = {r["txn_id"]: r for r in d.settlement_rows}
        booked = {r["txn_id"] for r in d.ledger_rows}
        for t in d.txns:
            assert gateway[t.txn_id] == (2 if t.problem == "duplicate" else 1)
            assert (t.txn_id in settled) == (t.problem != "missing_in_settlement")
            assert (t.txn_id in booked) == (t.problem != "missing_in_ledger")
            if t.txn_id in settled:
                diff = abs(Decimal(settled[t.txn_id]["settled_amount"]) - t.amount_inr)
                if t.problem == "amount_mismatch":
                    assert diff > Decimal("0.01"), t.txn_id  # outside the recon tolerance
                else:
                    assert diff == 0, t.txn_id


def test_late_settled_only_when_the_bank_file_is_late(small):
    assert any(d.settlement_late_days for d in small.days), "fixture should have a late file"
    for d in small.days:
        for t in d.txns:
            if d.expected_outcome(t) == "late_settled":
                assert d.settlement_late_days > 0 and t.problem is None


def test_malformed_records_are_actually_broken(small):
    bad = [r for r in _all_gateway(small) if not r.get("txn_id", "").startswith("TXN-")]
    assert len(bad) == sum(len(d.malformed) for d in small.days)
    for r in bad:
        broken_amount = not isinstance(r["amount_minor"], int)
        assert "txn_id" not in r or broken_amount or " 25:61" in r["event_ts"]


def test_channel_field_appears_from_the_schema_change_day(small, small_cfg):
    for number, d in enumerate(small.days, start=1):
        good = [
            r
            for h in range(24)
            for r in d.gateway_by_hour[h]
            if "BAD" not in r.get("txn_id", "BAD")
        ]
        has_channel = {"channel" in r for r in good}
        assert has_channel == {number >= small_cfg.schema_change_day}


def test_merchant_snapshot_shows_each_change_from_its_date(small):
    snapshots = {
        d.business_date: {m["merchant_id"]: m for m in d.merchants_snapshot} for d in small.days
    }
    changes = [c for d in small.days for c in d.merchant_changes]
    assert changes, "fixture should have merchant changes"
    for c in changes:
        assert snapshots[c.change_date][c.merchant_id][c.attribute] != c.old_value
        before = snapshots[c.change_date - timedelta(days=1)][c.merchant_id][c.attribute]
        assert before == c.old_value


def test_as_of_holds_back_files_that_have_not_arrived(small, tmp_path):
    late_day = next(d for d in small.days if d.settlement_late_days)
    as_of = late_day.business_date + timedelta(days=1)  # when it would normally land
    write_outputs(small, tmp_path, as_of)
    iso = late_day.business_date.isoformat()
    assert not list((tmp_path / "landing" / "settlement").rglob(f"settlement_{iso}.csv"))
    with (tmp_path / "manifest.csv").open(encoding="utf-8") as f:
        row = next(r for r in csv.DictReader(f) if r["path"].endswith(f"settlement_{iso}.csv"))
    assert row["written"] == "no"
    assert date.fromisoformat(row["arrival_date"]) > as_of
    # ground truth is the end state, so it still lists that day's transactions
    assert json.loads((tmp_path / "summary.json").read_text())["files_not_arrived_yet"] >= 1


def test_bank_files_sit_in_a_folder_named_after_their_arrival_day(small):
    # silver reads the delivery date from this folder; late settled depends on it
    for f in planned_files(small):
        if f["source"] == "settlement":
            folder = f["path"].split("/")[1]
            assert folder == f"received={f['arrival_date'].isoformat()}"
            late = (f["arrival_date"] - f["business_date"]).days - 1
            assert 0 <= late <= small.cfg.late_max_days


def test_ledger_full_load_is_day_one_with_dms_columns(small, tmp_path):
    write_outputs(small, tmp_path)
    table = pq.read_table(tmp_path / "landing" / LEDGER_FULL_LOAD)
    assert table.column_names[:2] == ["Op", "commit_ts"]
    assert set(table.column("Op").to_pylist()) == {"I"}
    assert table.num_rows == len(small.days[0].ledger_rows)
    assert str(table.schema.field("amount_inr").type) == "decimal128(12, 2)"


def test_refuses_to_clean_a_folder_it_did_not_create(small, tmp_path):
    (tmp_path / "notes.txt").write_text("mine")
    with pytest.raises(SystemExit):
        write_outputs(small, tmp_path)
    assert (tmp_path / "notes.txt").exists()


def test_spark_reads_the_gateway_files(small, tmp_path, spark):
    # the pipeline only depends on the file format; prove Spark can read it.
    # Explicit file list: listing a folder on Windows needs Hadoop's winutils.exe.
    write_outputs(small, tmp_path)
    files = sorted(str(p) for p in (tmp_path / "landing" / "gateway").rglob("*.json"))
    df = spark.read.json(files)
    assert df.count() == len(_all_gateway(small))
    assert {"txn_id", "amount_minor", "event_ts", "channel"} <= set(df.columns)
