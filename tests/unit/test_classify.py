"""Recon outcomes against the generator's ground truth, plus the rules one by one.
Pure DataFrame logic, so these run on the laptop as well as in CI."""

import csv
from dataclasses import replace
from datetime import date, timedelta
from decimal import Decimal

import pytest

from generator.config import load_generator_config
from generator.run import generate, write_outputs
from recon.ingestion.autoloader import add_ingest_metadata
from recon.ingestion.bronze import with_quarantine_reason
from recon.ingestion.sources import SOURCES
from recon.reconcile.classify import OUTCOMES, classify, recon_window
from recon.transforms.gateway import clean_gateway, one_row_per_txn
from recon.transforms.ledger import last_change_per_entry
from recon.transforms.settlement import latest_settlement_lines

GRACE = 3


def _bronze(spark, landing, source):
    spec = SOURCES[source]
    files = sorted(str(p) for p in (landing / source).rglob("*") if p.is_file())
    reader = spark.read.format(spec.file_format).options(**spec.reader_options)
    if spec.schema_hints:
        reader = reader.schema(spec.schema_hints)
    return with_quarantine_reason(add_ingest_metadata(reader.load(files), "t"), spec)


@pytest.fixture(scope="module")
def silver(spark, tmp_path_factory):
    """The three silver inputs, built with the silver transforms (no Delta needed)."""
    out = tmp_path_factory.mktemp("recon")
    # late_file_rate 0.4 so a short run still has late bank files to test
    gen = replace(
        load_generator_config(),
        days=8,
        txns_per_day=250,
        late_file_rate=0.4,
        ledger_double_bookings=4,
    )
    ds = generate(gen)
    write_outputs(ds, out)
    landing = out / "landing"
    txns = one_row_per_txn(clean_gateway(_bronze(spark, landing, "gateway"))).cache()
    bank = latest_settlement_lines(_bronze(spark, landing, "settlement")).cache()
    ledger = last_change_per_entry(_bronze(spark, landing, "ledger")).cache()
    with (out / "ground_truth" / "transactions.csv").open(encoding="utf-8") as f:
        truth = {r["txn_id"]: r for r in csv.DictReader(f)}
    return ds, txns, bank, ledger, truth


def test_window_is_the_days_a_bank_file_can_still_arrive_for():
    assert recon_window(date(2026, 12, 13), 3) == (date(2026, 12, 9), date(2026, 12, 12))


def test_final_outcome_matches_the_ground_truth_for_every_transaction(silver):
    ds, txns, bank, ledger, truth = silver
    assert any(d.settlement_late_days for d in ds.days[1:]), "fixture needs a late file"
    days = [d.business_date for d in ds.days]
    got = {}
    for d in days:
        # the last run that re-checks day d is the one where its outcome is final
        as_of = d + timedelta(days=1 + GRACE)
        rows = classify(txns, bank, ledger, as_of, GRACE).filter(f"business_date = '{d}'")
        for r in rows.collect():
            assert r.is_final
            got[r.txn_id] = r.outcome
    expected = {t: r["expected_outcome"] for t, r in truth.items()}
    expected = {t: o for t, o in expected.items() if o != "quarantined"}
    wrong = {t: (got.get(t), o) for t, o in expected.items() if got.get(t) != o}
    assert not wrong, list(wrong.items())[:10]
    assert set(got) == set(expected)  # nothing extra, e.g. no missing_in_gateway
    outcomes = set(expected.values())
    assert {"duplicate", "amount_mismatch", "late_settled", "missing_in_ledger"} <= outcomes


def test_late_file_shows_missing_first_then_late_settled(silver):
    ds, txns, bank, ledger, _ = silver
    late = next(d for d in ds.days if d.settlement_late_days and d is not ds.days[0])
    d = late.business_date
    on_time = classify(txns, bank, ledger, d + timedelta(days=1), GRACE)
    # the run on the day the file arrives already sees it
    after = classify(txns, bank, ledger, d + timedelta(days=1 + late.settlement_late_days), GRACE)

    def counts(df):
        return {r.outcome: r["count"] for r in df.filter(f"business_date = '{d}'")
                .groupBy("outcome").count().collect()}  # fmt: skip

    first, then = counts(on_time), counts(after)
    assert "late_settled" not in first and first["missing_in_settlement"] > 0
    assert then["late_settled"] > 0
    assert then.get("missing_in_settlement", 0) < first["missing_in_settlement"]


def test_rerun_for_the_same_date_gives_the_same_rows(silver):
    _, txns, bank, ledger, _ = silver
    as_of = silver[0].days[4].business_date
    a = classify(txns, bank, ledger, as_of, GRACE).collect()
    b = classify(txns, bank, ledger, as_of, GRACE).collect()
    assert sorted(map(tuple, a)) == sorted(map(tuple, b))


# --- single rules ----------------------------------------------------------

D = date(2026, 12, 9)
TX = "txn_id STRING, business_date DATE, merchant_id STRING, amount DECIMAL(12,2), "
TX += "currency STRING, received_count INT"
ST = "settlement_id STRING, txn_id STRING, merchant_id STRING, txn_date DATE, "
ST += "settled_amount DECIMAL(12,2), received_date DATE"
LG = "entry_id STRING, txn_id STRING, merchant_id STRING, amount_inr DECIMAL(12,2), "
LG += "booked_at TIMESTAMP, is_deleted BOOLEAN"


def _one(spark, tx=(), st=(), lg=(), as_of=D + timedelta(days=4)):
    from datetime import datetime

    booked = datetime(2026, 12, 9, 6, 0)  # 11:30 IST
    out = classify(
        spark.createDataFrame(list(tx), TX),
        spark.createDataFrame(list(st), ST),
        spark.createDataFrame([(*r[:4], booked, r[4]) for r in lg], LG),
        as_of,
        GRACE,
    )
    return {r.txn_id: r for r in out.collect()}


def _tx(n=1, amount="100.00"):
    return ("T1", D, "M1", Decimal(amount), "INR", n)


def _st(amount="100.00", received=D + timedelta(days=1)):
    return ("S1", "T1", "M1", D, Decimal(amount), received)


def _lg(amount="100.00", deleted=False, entry="E1"):
    return (entry, "T1", "M1", Decimal(amount), deleted)


@pytest.mark.parametrize(
    ("tx", "st", "lg", "outcome"),
    [
        ([_tx()], [_st()], [_lg()], "matched"),
        ([_tx(n=2)], [_st("90.00")], [_lg()], "duplicate"),
        ([_tx()], [_st()], [_lg(deleted=True)], "missing_in_ledger"),
        ([_tx()], [], [_lg()], "missing_in_settlement"),
        ([_tx()], [_st("100.01")], [_lg()], "matched"),  # within a paisa
        ([_tx()], [_st("100.02")], [_lg()], "amount_mismatch"),
        ([_tx()], [_st(received=D + timedelta(days=2))], [_lg()], "late_settled"),
        ([_tx()], [_st("99.00", D + timedelta(days=3))], [_lg()], "amount_mismatch"),
        ([], [_st()], [_lg()], "missing_in_gateway"),
    ],
)
def test_each_rule(spark, tx, st, lg, outcome):
    assert _one(spark, tx, st, lg)["T1"].outcome == outcome


def test_bank_line_received_after_the_as_of_date_does_not_count_yet(spark):
    row = _one(spark, [_tx()], [_st(received=D + timedelta(days=3))], [_lg()], D + timedelta(2))
    assert row["T1"].outcome == "missing_in_settlement"
    assert not row["T1"].is_final


def test_two_live_ledger_entries_keep_the_outcome_and_show_the_count(spark):
    row = _one(spark, [_tx()], [_st()], [_lg(), _lg(entry="E2")])["T1"]
    assert (row.outcome, row.ledger_entry_count) == ("matched", 2)


def test_every_outcome_code_is_in_the_break_type_list():
    assert len({o.code for o in OUTCOMES}) == 7
