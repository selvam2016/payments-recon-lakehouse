"""Ledger change files: commit order must rebuild the expected ledger, any other
order must not, and the step 3 ground truth must stay true."""

import hashlib
from collections import Counter
from dataclasses import replace
from datetime import timedelta

import pyarrow.parquet as pq
import pytest

from generator.config import load_generator_config
from generator.ledger_cdc import export_time
from generator.replay import apply_changes, compare, history, read_ledger_events
from generator.run import generate, write_outputs


@pytest.fixture(scope="module")
def cfg():
    # 5 days, more changes than usual so every case shows up in a small run
    return replace(
        load_generator_config(),
        days=5,
        txns_per_day=300,
        ledger_status_updates=15,
        ledger_amount_corrections=6,
        ledger_double_bookings=6,
    )


@pytest.fixture(scope="module")
def ds(cfg):
    return generate(cfg)


@pytest.fixture(scope="module")
def written(ds, tmp_path_factory):
    out = tmp_path_factory.mktemp("cdc")
    write_outputs(ds, out)
    return out


def test_commit_order_rebuilds_the_expected_ledger(written):
    expected = pq.read_table(written / "ground_truth" / "ledger_final.parquet").to_pylist()
    result = compare(apply_changes(read_ledger_events(written / "landing")), expected)
    assert result["missing"] == result["extra"] == result["different"] == 0


@pytest.mark.parametrize("order", ["reverse", "shuffle"])
def test_any_other_order_gives_a_wrong_ledger(written, order):
    expected = pq.read_table(written / "ground_truth" / "ledger_final.parquet").to_pylist()
    result = compare(apply_changes(read_ledger_events(written / "landing"), order), expected)
    assert result["extra"] + result["different"] > 0


def test_final_ledger_still_matches_the_ground_truth(ds):
    # one entry per booked transaction, at the amount the recon expects
    # plus the last day's extra entries: their delete is in a file after this run
    booked = {r["entry_id"]: r for d in ds.days for r in d.ledger_rows}
    final = {r["entry_id"]: r for r in ds.ledger.final_rows}
    last = ds.days[-1].business_date.isoformat()
    pending = {
        sc["entry_id"]
        for sc in ds.ledger.scenarios
        if sc["scenario"] == "double_booking" and sc["change_date"] == last
    }
    assert final.keys() == booked.keys() | pending
    for eid, row in ((k, v) for k, v in final.items() if k in booked):
        assert row["amount_inr"] == booked[eid]["amount_inr"]
        assert row["txn_id"] == booked[eid]["txn_id"]
    missing = {t.txn_id for d in ds.days for t in d.txns if t.problem == "missing_in_ledger"}
    assert not missing & {r["txn_id"] for r in final.values()}


def test_change_files_are_in_commit_order_and_before_export(ds):
    assert [f.business_date for f in ds.ledger.files] == [d.business_date for d in ds.days[1:]]
    for f in ds.ledger.files:
        stamps = [r["commit_ts"] for r in f.rows]
        assert stamps == sorted(stamps)
        assert {r["Op"] for r in f.rows} <= {"I", "U", "D"}
        assert stamps[-1] < export_time(f.business_date)


def test_every_case_is_in_the_files(ds):
    kinds = Counter(s["scenario"] for s in ds.ledger.scenarios)
    assert kinds["status_update"] and kinds["amount_correction"] and kinds["double_booking"]
    # several changes to one row inside one file (I then U, sometimes U again)
    per_key = Counter((f.business_date, r["entry_id"]) for f in ds.ledger.files for r in f.rows)
    assert max(per_key.values()) >= 2
    # a delete in one file removes a row inserted in an earlier file
    inserted_in = {
        r["entry_id"]: f.business_date for f in ds.ledger.files for r in f.rows if r["Op"] == "I"
    }
    later = [
        r
        for f in ds.ledger.files
        for r in f.rows
        if r["Op"] == "D" and inserted_in[r["entry_id"]] < f.business_date
    ]
    assert later


def test_amount_correction_starts_wrong_and_ends_right(ds):
    fixes = {s["entry_id"] for s in ds.ledger.scenarios if s["scenario"] == "amount_correction"}
    final = {r["entry_id"]: r for r in ds.ledger.final_rows}
    for eid in fixes:
        rows = [r for f in ds.ledger.files for r in f.rows if r["entry_id"] == eid]
        assert rows[0]["Op"] == "I" and rows[0]["amount_inr"] != final[eid]["amount_inr"]
        assert rows[-1]["amount_inr"] == final[eid]["amount_inr"]


def test_change_files_do_not_alter_the_step_3_files(cfg, tmp_path):
    # changes use their own random stream: turning them off leaves every other file as is
    quiet = replace(
        cfg, ledger_status_updates=0, ledger_amount_corrections=0, ledger_double_bookings=0
    )
    write_outputs(generate(cfg), tmp_path / "with")
    write_outputs(generate(quiet), tmp_path / "without")

    def digest(root):
        files = (p for p in sorted((root / "landing").rglob("*")) if p.is_file())
        return {
            p.relative_to(root).as_posix(): hashlib.sha256(p.read_bytes()).hexdigest()
            for p in files
            if "ledger/changes" not in p.as_posix()
        }

    assert digest(tmp_path / "with") == digest(tmp_path / "without")


def test_a_day_is_the_same_however_many_days_are_generated(cfg, tmp_path):
    # Landed files must never change. Auto Loader tracks files by path, so a
    # rewritten file is skipped (found on 12 Dec: 3 Dec's ledger file used to
    # differ between a 3-day and a 16-day run).
    write_outputs(generate(replace(cfg, days=3)), tmp_path / "short")
    write_outputs(generate(cfg), tmp_path / "long")

    def files(root):
        return {
            p.relative_to(root).as_posix(): p.read_bytes()
            for p in (root / "landing").rglob("*")
            if p.is_file()
        }

    short, long = files(tmp_path / "short"), files(tmp_path / "long")
    assert short
    for path, content in short.items():
        assert long.get(path) == content, path


def test_change_file_arrives_the_next_morning(ds, tmp_path):
    day = ds.days[2].business_date
    write_outputs(ds, tmp_path, as_of=day)
    changes = tmp_path / "landing" / "ledger" / "changes"
    assert (changes / (day - timedelta(days=1)).isoformat()).exists()
    assert not (changes / day.isoformat()).exists()


def test_spark_reads_a_change_file(written, spark):
    path = next((written / "landing" / "ledger" / "changes").rglob("*.parquet"))
    df = spark.read.parquet(str(path))
    assert df.columns[:2] == ["Op", "commit_ts"]
    assert dict(df.dtypes)["amount_inr"] == "decimal(12,2)"


def test_history_lists_an_entry_in_commit_order(ds, written):
    fix = next(s for s in ds.ledger.scenarios if s["scenario"] == "amount_correction")
    lines = history(read_ledger_events(written / "landing"), fix["entry_id"])
    assert [line.split()[0] for line in lines][:2] == ["I", "U"]
