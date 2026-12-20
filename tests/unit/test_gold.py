"""Gold: dimension rows, keys and the bounded writes. The pure parts run anywhere;
the end-to-end part writes Delta tables, so it runs in CI."""

import csv
import sys
from dataclasses import replace
from datetime import date, timedelta

import pytest
from pyspark.sql import functions as F

from generator.config import load_generator_config
from generator.run import generate, write_outputs
from recon.ingestion.bronze import quarantine_view_sql
from recon.ingestion.sources import SOURCES
from recon.quality.checks import load_checks
from recon.quality.runner import (
    DataQualityError,
    _tables,
    critical_failures,
    evaluate,
    raise_on_critical,
    run_checks,
    run_dates,
    write_results,
)
from recon.quality.serving import serving_views_sql
from recon.reconcile.classify import OUTCOMES, RESULT_COLUMNS
from recon.reconcile.gold import (
    DDL_COLUMNS,
    GRAIN,
    as_of_dates,
    break_type_rows,
    date_rows,
    run_recon,
    with_keys,
)
from recon.transforms.silver import SILVER, run_table
from recon.utils.config import DEFAULT_CONF_DIR, table_name
from tests.lakehouse import create_schemas, load_bronze, make_cfg

needs_delta = pytest.mark.skipif(
    sys.platform == "win32", reason="Delta needs winutils.exe on Windows; runs in CI"
)


def test_ddl_columns_are_parsed_past_commas_in_types_and_comments():
    assert DDL_COLUMNS["dim_date"][-3:] == ("year", "fiscal_year", "is_weekend")
    assert "amount_diff" in DDL_COLUMNS["fact_recon_result"]


def test_recon_result_table_has_every_classify_column():
    want = {"break_type" if c == "outcome" else c for c in RESULT_COLUMNS}
    assert want <= set(DDL_COLUMNS["fact_recon_result"])


def test_every_gold_table_has_a_grain():
    assert set(GRAIN) == set(DDL_COLUMNS)


def test_dim_date_keys_and_indian_fiscal_year(spark):
    rows = {r.date_key: r for r in date_rows(spark, date(2027, 3, 31), date(2027, 4, 1)).collect()}
    assert rows[20270331].fiscal_year == "FY2026-27"
    assert rows[20270401].fiscal_year == "FY2027-28"
    assert rows[20270331].day_name == "Wednesday" and not rows[20270331].is_weekend


def test_break_types_follow_the_rule_order(spark):
    rows = sorted(break_type_rows(spark).collect(), key=lambda r: r.rule_order)
    assert [r.break_type for r in rows] == [o.code for o in OUTCOMES]
    assert {r.break_type for r in rows if not r.is_break} == {"matched", "late_settled"}


def test_backfill_is_one_run_per_day_oldest_first():
    assert as_of_dates(date(2026, 12, 13), None) == [date(2026, 12, 13)]
    days = as_of_dates(date(2026, 12, 13), date(2026, 12, 11))
    assert days == [date(2026, 12, 11), date(2026, 12, 12), date(2026, 12, 13)]
    with pytest.raises(ValueError):
        as_of_dates(date(2026, 12, 1), date(2026, 12, 2))


def test_payment_gets_the_merchant_version_valid_on_its_date(spark):
    merchants = spark.createDataFrame(
        [(1, "M1", date(2026, 12, 1), date(2026, 12, 5)),
         (2, "M1", date(2026, 12, 5), date(9999, 12, 31))],
        "merchant_sk BIGINT, merchant_id STRING, valid_from DATE, valid_to DATE",
    )  # fmt: skip
    txns = spark.createDataFrame(
        [("T1", "M1", date(2026, 12, 4)), ("T2", "M1", date(2026, 12, 5)),
         ("T3", "M9", date(2026, 12, 5))],
        "txn_id STRING, merchant_id STRING, business_date DATE",
    )  # fmt: skip
    got = {r.txn_id: r for r in with_keys(txns, merchants, "business_date").collect()}
    assert (got["T1"].merchant_sk, got["T2"].merchant_sk, got["T3"].merchant_sk) == (1, 2, None)
    assert got["T1"].date_key == 20261204


# --- end to end on Delta ----------------------------------------------------


@pytest.fixture(scope="module")
def gold(spark, tmp_path_factory):
    if sys.platform == "win32":
        pytest.skip("Delta needs winutils.exe on Windows; runs in CI")
    tmp = tmp_path_factory.mktemp("gold")
    gen = replace(load_generator_config(), days=8, txns_per_day=200, late_file_rate=0.4)
    ds = generate(gen)
    write_outputs(ds, tmp / "out")
    cfg = make_cfg(tmp, "g")
    create_schemas(spark, cfg)
    load_bronze(spark, cfg, tmp / "out" / "landing")
    spark.sql(quarantine_view_sql(cfg, list(SOURCES)))
    for name in SILVER:
        run_table(spark, cfg, name, "silver-1")
    first = ds.days[0].business_date + timedelta(days=1)
    last = ds.days[-1].business_date + timedelta(days=4)
    runs = {d: run_recon(spark, cfg, d, f"run-{d}") for d in as_of_dates(last, first)}
    with (tmp / "out" / "ground_truth" / "transactions.csv").open(encoding="utf-8") as f:
        truth = {r["txn_id"]: r["expected_outcome"] for r in csv.DictReader(f)}
    return cfg, ds, runs, truth


def _t(spark, cfg, name):
    return spark.table(table_name(cfg, "gold", name))


def _rows(df):
    return sorted(tuple(r) for r in df.drop("_updated_at", "_run_id").collect())


@needs_delta
def test_recon_latest_matches_the_ground_truth(spark, gold):
    cfg, _, _, truth = gold
    latest = {r.txn_id: r for r in _t(spark, cfg, "recon_latest").collect()}
    expected = {t: o for t, o in truth.items() if o != "quarantined"}
    assert {t: r.break_type for t, r in latest.items()} == expected
    assert all(r.is_final for r in latest.values())
    assert all(r.merchant_sk is not None for r in latest.values())


@needs_delta
def test_history_keeps_one_row_per_txn_per_run(spark, gold):
    cfg, _, runs, _ = gold
    res = _t(spark, cfg, "fact_recon_result")
    dupes = res.groupBy("as_of_date", "txn_id").count().filter("count > 1").count()
    assert dupes == 0
    per_run = {r.as_of_date: r["count"] for r in res.groupBy("as_of_date").count().collect()}
    assert per_run == {d: c["rows_out"] for d, c in runs.items() if c["rows_out"]}


@needs_delta
def test_late_file_clears_in_a_later_run(spark, gold):
    cfg, ds, _, _ = gold
    late = next(d for d in ds.days[1:] if d.settlement_late_days)
    res = _t(spark, cfg, "fact_recon_result").filter(
        F.col("business_date") == F.lit(late.business_date)
    )
    on_time = late.business_date + timedelta(days=1)
    arrived = on_time + timedelta(days=late.settlement_late_days)
    before = {r.break_type for r in res.filter(F.col("as_of_date") == on_time).collect()}
    after = {r.break_type for r in res.filter(F.col("as_of_date") == arrived).collect()}
    assert "late_settled" not in before and "missing_in_settlement" in before
    assert "late_settled" in after


@needs_delta
def test_rerunning_a_date_changes_nothing(spark, gold):
    cfg, ds, runs, _ = gold
    names = ("fact_recon_result", "fact_transaction", "fact_settlement", "dim_date",
             "dim_break_type")  # fmt: skip
    before = {n: _rows(_t(spark, cfg, n)) for n in names}
    as_of = sorted(runs)[3]
    again = run_recon(spark, cfg, as_of, "rerun")
    assert again["rows_out"] == runs[as_of]["rows_out"]
    assert {n: _rows(_t(spark, cfg, n)) for n in names} == before


@needs_delta
def test_facts_have_one_row_per_grain_and_every_row_keyed(spark, gold):
    cfg, _, _, truth = gold
    txn = _t(spark, cfg, "fact_transaction")
    assert txn.count() == txn.select("txn_id").distinct().count()
    assert txn.count() == sum(o != "quarantined" for o in truth.values())
    bank = _t(spark, cfg, "fact_settlement")
    assert bank.count() == bank.select("settlement_id").distinct().count()
    for df in (txn, bank):
        assert df.filter("date_key IS NULL OR merchant_sk IS NULL").count() == 0
    dim_date = _t(spark, cfg, "dim_date")
    assert txn.join(dim_date, "date_key", "left_anti").count() == 0


# --- data quality on the built tables -----------------------------------------


@pytest.fixture(scope="module")
def dq(spark, gold):
    cfg, ds, _, _ = gold
    as_of = ds.days[-1].business_date + timedelta(days=1)  # the daily run after the last day
    checks = load_checks(DEFAULT_CONF_DIR / "dq.yml")
    results = run_checks(spark, cfg, checks, as_of, as_of, "dq-1")
    return cfg, as_of, checks, results


@needs_delta
def test_clean_data_passes_every_critical_check(dq):
    _, _, checks, results = dq
    assert len(results) == len(checks)
    assert critical_failures(results) == []
    assert not [r for r in results if r["status"] == "error"], results
    raise_on_critical(results)


@needs_delta
def test_dq_results_are_replaced_on_a_retry(spark, dq):
    cfg, as_of, checks, results = dq
    write_results(spark, cfg, results)
    write_results(spark, cfg, results)  # task retry: same run id
    table = spark.table(table_name(cfg, "ops", "dq_result"))
    assert table.filter(f"run_id = 'dq-1' AND as_of_date = '{as_of}'").count() == len(checks)
    assert table.select("check_name").distinct().count() == len(checks)


def _check(name):
    return next(c for c in load_checks(DEFAULT_CONF_DIR / "dq.yml") if c.name == name)


@needs_delta
def test_a_rerun_that_appended_would_fail_the_uniqueness_check(spark, dq):
    cfg, as_of, _, _ = dq
    tables, dates = _tables(cfg), run_dates(cfg, as_of, as_of)
    fact = tables["gold.fact_recon_result"]
    spark.sql(
        f"SELECT * FROM {fact} UNION ALL SELECT * FROM {fact} WHERE as_of_date = DATE'{as_of}'"
    ).createOrReplaceTempView("appended_twice")
    out = evaluate(
        spark,
        _check("recon_one_row_per_txn_per_run"),
        {**tables, "gold.fact_recon_result": "appended_twice"},
        dates,
    )
    assert out["failing_rows"] == spark.table(fact).filter(f"as_of_date = '{as_of}'").count()


@needs_delta
def test_dropped_results_fail_the_balance_check_and_stop_the_run(spark, dq):
    cfg, as_of, _, _ = dq
    tables, dates = _tables(cfg), run_dates(cfg, as_of, as_of)
    fact = tables["gold.fact_recon_result"]
    # what a bad join would leave: every remaining row unique, not null, known type
    spark.sql(
        f"SELECT * FROM {fact} WHERE NOT (as_of_date = DATE'{as_of}' AND break_type = 'matched')"
    ).createOrReplaceTempView("matched_dropped")
    dropped = {**tables, "gold.fact_recon_result": "matched_dropped"}
    for name in ("recon_one_row_per_txn_per_run", "recon_break_type_known"):
        assert evaluate(spark, _check(name), dropped, dates)["failing_rows"] == 0
    out = evaluate(spark, _check("recon_every_payment_has_a_result"), dropped, dates)
    assert out["failing_rows"] > 0
    row = {"check_name": "balance", "severity": "critical", "status": "failed",
           "failing_rows": out["failing_rows"]}  # fmt: skip
    with pytest.raises(DataQualityError):
        raise_on_critical([row])


@needs_delta
def test_recon_published_stops_at_the_last_day_that_passed(spark, gold, dq):
    cfg, ds, runs, _ = gold
    _, as_of, _, results = dq
    later = max(runs)  # a later run that exists in fact_recon_result
    write_results(spark, cfg, results)  # as_of passed
    view = table_name(cfg, "gold", "recon_published")

    def bad(run_id, status, minutes):
        # checked_at tells the view which run of a date is the latest
        at = results[0]["checked_at"] + timedelta(minutes=minutes)
        return [dict(r, run_id=run_id, as_of_date=later, checked_at=at,
                     status=status if r["severity"] == "critical" else "passed")
                for r in results]  # fmt: skip

    write_results(spark, cfg, bad("red-run", "failed", 1))
    for statement in serving_views_sql(cfg):
        spark.sql(statement)
    pub = spark.table(view)
    assert {r[0] for r in pub.select("published_through").distinct().collect()} == {as_of}
    assert pub.filter(f"as_of_date > DATE'{as_of}'").count() == 0
    assert pub.count() == pub.select("txn_id").distinct().count()

    # finance can see why the dashboard stopped moving
    status = spark.table(table_name(cfg, "gold", "recon_status")).filter("is_latest").first()
    assert (status.as_of_date, status.checks_status) == (later, "failed")
    assert status.published_through == as_of

    # fixed and rerun: the same date passes, and the view moves forward
    write_results(spark, cfg, bad("repair-run", "passed", 2))
    latest = spark.table(table_name(cfg, "gold", "recon_latest"))
    assert {r[0] for r in spark.table(view).select("published_through").distinct().collect()} \
        == {later}  # fmt: skip
    assert spark.table(view).count() == latest.count()

    # every break is in recon_breaks exactly once, whatever it joins
    broken = latest.filter(F.col("break_type").isin([o.code for o in OUTCOMES if o.is_break]))
    breaks = spark.table(table_name(cfg, "gold", "recon_breaks"))
    assert breaks.count() == broken.count() == breaks.select("txn_id").distinct().count()
