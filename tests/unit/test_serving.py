"""The views behind the dashboard, on temp views so they run on the laptop too."""

from datetime import date, datetime
from decimal import Decimal

import pytest

from recon.quality.checks import load_checks
from recon.quality.runner import evaluate, run_dates
from recon.quality.serving import (
    ARRIVAL_CHECK,
    breaks_select,
    serving_views_sql,
    status_select,
)
from recon.reconcile.gold import break_type_rows
from recon.utils.config import DEFAULT_CONF_DIR, load_config

DAY = date(2026, 12, 10)
THROUGH = date(2026, 12, 13)


@pytest.fixture
def breaks(spark):
    # txn, type, received, gateway amount + currency, ledger INR, settled INR, diff
    rows = [
        ("MIS", "amount_mismatch", 1, "500.00", "INR", "500.00", "498.00", "-2.00"),
        ("DUP", "duplicate", 3, "100.00", "INR", "100.00", "100.00", "0.00"),
        ("NOBANK", "missing_in_settlement", 1, "10.00", "USD", "850.00", None, None),
        ("NOLEDGER", "missing_in_ledger", 1, "10.00", "USD", None, "851.00", None),
        ("ONLYGW", "missing_in_ledger", 1, "300.00", "INR", None, None, None),
        ("FOREIGN", "missing_in_ledger", 1, "10.00", "USD", None, None, None),
        ("LATE", "late_settled", 1, "70.00", "INR", "70.00", "70.00", "0.00"),
        ("OK", "matched", 1, "70.00", "INR", "70.00", "70.00", "0.00"),
    ]

    def dec(v):
        return None if v is None else Decimal(v)

    spark.createDataFrame(
        [(t, b, DAY, "M1", 1, n, dec(g), c, dec(led), dec(s), dec(d), False, THROUGH)
         for t, b, n, g, c, led, s, d in rows],
        "txn_id STRING, break_type STRING, business_date DATE, merchant_id STRING, "
        "merchant_sk BIGINT, received_count INT, gateway_amount DECIMAL(12,2), "
        "gateway_currency STRING, ledger_amount_inr DECIMAL(12,2), settled_amount DECIMAL(12,2), "
        "amount_diff DECIMAL(13,2), is_final BOOLEAN, published_through DATE",
    ).createOrReplaceTempView("sv_published")  # fmt: skip
    break_type_rows(spark).createOrReplaceTempView("sv_types")
    # two versions of the merchant: joining on merchant_id would double every break
    spark.createDataFrame(
        [(1, "M1", "Old Name"), (2, "M1", "New Name")],
        "merchant_sk BIGINT, merchant_id STRING, merchant_name STRING",
    ).createOrReplaceTempView("sv_merchants")
    out = spark.sql(breaks_select("sv_published", "sv_types", "sv_merchants")).collect()
    assert len(out) == len({r.txn_id for r in out})
    return {r.txn_id: r for r in out}


def test_only_breaks_are_listed(breaks):
    assert set(breaks) == {"MIS", "DUP", "NOBANK", "NOLEDGER", "ONLYGW", "FOREIGN"}


@pytest.mark.parametrize(
    ("txn", "value"),
    [
        ("MIS", "2.00"),  # only the difference, as a positive number
        ("DUP", "200.00"),  # two extra copies
        ("NOBANK", "850.00"),  # booked INR, not the 10 dollars
        ("NOLEDGER", "851.00"),
        ("ONLYGW", "300.00"),
        ("FOREIGN", None),  # no rate, so no rupee value
    ],
)
def test_break_value_in_rupees(breaks, txn, value):
    assert breaks[txn].value_inr == (None if value is None else Decimal(value))


def test_break_age_and_merchant_version(breaks):
    assert breaks["MIS"].age_days == 3
    assert breaks["MIS"].merchant_name == "Old Name"


def test_status_uses_the_latest_run_of_each_date(spark):
    def row(day, run, minute, check, severity, status):
        at = datetime(2026, 12, day, 7, minute)
        return (date(2026, 12, day), run, check, severity, status, at)

    rows = [
        row(10, "a", 0, "keys", "critical", "passed"),  # before the arrival check existed
        row(11, "b", 0, "keys", "critical", "failed"),
        row(11, "c", 5, "keys", "critical", "passed"),  # repaired
        row(11, "c", 5, ARRIVAL_CHECK, "warning", "failed"),
        row(12, "d", 0, "keys", "critical", "error"),
        row(12, "d", 0, ARRIVAL_CHECK, "warning", "passed"),
    ]
    spark.createDataFrame(
        rows,
        "as_of_date DATE, run_id STRING, check_name STRING, severity STRING, status STRING, "
        "checked_at TIMESTAMP",
    ).createOrReplaceTempView("sv_dq")
    out = {r.as_of_date.day: r for r in spark.sql(status_select("sv_dq")).collect()}
    assert {d: r.checks_status for d, r in out.items()} == {
        10: "passed", 11: "passed", 12: "failed"}  # fmt: skip
    assert {d: r.bank_file for d, r in out.items()} == {
        10: "not checked", 11: "not arrived", 12: "arrived"}  # fmt: skip
    assert out[11].warnings == 1
    assert {r.published_through for r in out.values()} == {date(2026, 12, 11)}
    assert [d for d, r in out.items() if r.is_latest] == [12]


@pytest.mark.parametrize(
    ("received", "failing"),
    [(date(2026, 12, 10), 0), (date(2026, 12, 13), 1), (None, 1)],
)
def test_bank_file_check(spark, received, failing):
    # an older file landing today must not count as yesterday's file
    rows = [(date(2026, 12, 8), date(2026, 12, 10))]
    if received:
        rows.append((date(2026, 12, 9), received))
    spark.createDataFrame(rows, "txn_date DATE, received_date DATE").createOrReplaceTempView(
        "sv_bank"
    )
    check = next(c for c in load_checks(DEFAULT_CONF_DIR / "dq.yml") if c.name == ARRIVAL_CHECK)
    assert check.severity == "warning"
    dates = run_dates(load_config("dev"), date(2026, 12, 10), date(2026, 12, 10))
    out = evaluate(spark, check, {"silver.settlement": "sv_bank"}, dates)
    assert out["failing_rows"] == failing
    assert out["sample"] == ("2026-12-09" if failing else None)


def test_views_are_created_in_dependency_order():
    names = [s.split("VIEW ")[1].split()[0] for s in serving_views_sql(load_config("dev"))]
    assert names == [f"payflow_dev.gold.{v}" for v in
                     ("recon_published", "recon_breaks", "recon_status")]  # fmt: skip
