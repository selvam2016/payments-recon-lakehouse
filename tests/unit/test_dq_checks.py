"""DQ checks on plain DataFrames and temp views, so they run on the laptop too."""

from datetime import date
from pathlib import Path

import pytest
import yaml

from recon.quality.checks import (
    Check,
    accepted_values_failures,
    load_checks,
    not_null_failures,
    render,
    unique_failures,
    volume_change,
)
from recon.quality.runner import (
    DataQualityError,
    _tables,
    evaluate,
    raise_on_critical,
    run_dates,
)
from recon.utils.config import DEFAULT_CONF_DIR, load_config

DQ = DEFAULT_CONF_DIR / "dq.yml"


def test_the_real_dq_file_loads_and_has_the_rerun_and_balance_checks():
    checks = {c.name: c for c in load_checks(DQ)}
    for name in ("recon_one_row_per_txn_per_run", "recon_every_payment_has_a_result",
                 "recon_every_result_has_a_payment"):  # fmt: skip
        assert checks[name].severity == "critical"
    assert checks["ledger_double_booking_pending"].severity == "warning"


def test_every_table_and_placeholder_in_the_dq_file_resolves():
    cfg = load_config("dev")
    tables = _tables(cfg)
    dates = run_dates(cfg, date(2026, 12, 13), date(2026, 12, 13))
    for c in load_checks(DQ):
        for text in (c.sql, c.where):
            if text:
                assert "{" not in render(text, tables, dates), c.name
        if c.table:
            assert c.table in tables, c.name
        if c.values_from:
            assert c.values_from.rsplit(".", 1)[0] in tables, c.name


def test_window_dates_match_the_recon_window():
    dates = run_dates(load_config("dev"), date(2026, 12, 13), date(2026, 12, 14))
    assert (dates["window_start"], dates["window_end"]) == ("2026-12-09", "2026-12-12")
    assert dates["run_date"] == "2026-12-14"


def _write(tmp_path: Path, checks: list[dict]) -> Path:
    p = tmp_path / "dq.yml"
    p.write_text(yaml.safe_dump({"checks": checks}), encoding="utf-8")
    return p


GOOD = {"name": "a", "type": "unique", "table": "silver.transactions", "columns": ["txn_id"],
        "severity": "critical"}  # fmt: skip


@pytest.mark.parametrize(
    ("change", "message"),
    [
        ({"type": "uniq"}, "unknown type"),
        ({"severity": "high"}, "severity"),
        ({"columns": []}, "needs"),
        ({"colums": ["x"]}, "unknown fields"),
    ],
)
def test_a_typo_in_the_dq_file_fails_at_load(tmp_path, change, message):
    with pytest.raises(ValueError, match=message):
        load_checks(_write(tmp_path, [{**GOOD, **change}]))


def test_repeated_check_name_fails_at_load(tmp_path):
    with pytest.raises(ValueError, match="repeated"):
        load_checks(_write(tmp_path, [GOOD, GOOD]))


def test_render_refuses_unknown_tables_and_placeholders():
    tables = {"gold.x": "cat.gold.x"}
    assert render("SELECT * FROM {gold.x} WHERE d = '{as_of}'", tables, {"as_of": "2026-12-13"}) \
        == "SELECT * FROM cat.gold.x WHERE d = '2026-12-13'"  # fmt: skip
    with pytest.raises(KeyError):
        render("{gold.y}", tables, {})
    with pytest.raises(KeyError):
        render("{asof}", tables, {})


def test_row_level_checks(spark):
    df = spark.createDataFrame(
        [("T1", "matched"), ("T1", "duplicate"), (None, "oops"), ("T3", None)],
        "txn_id STRING, break_type STRING",
    )
    assert not_null_failures(df, ("txn_id",)).count() == 1
    assert [r.txn_id for r in unique_failures(df, ("txn_id",)).collect()] == ["T1"]
    bad = accepted_values_failures(df, "break_type", ["matched", "duplicate"])
    assert sorted(str(r.break_type) for r in bad.collect()) == ["None", "oops"]


@pytest.mark.parametrize(
    ("observed", "history", "failed"),
    [
        (2000, [1990, 2010, 2000, 1995], False),
        (900, [1990, 2010, 2000, 1995], True),  # half the hourly files missing
        (3100, [1990, 2010, 2000, 1995], True),
        (10, [0, 0, 2000, 1990], False),  # only 2 days of history: can't judge
    ],
)
def test_volume_change(observed, history, failed):
    assert volume_change(observed, history, 0.5)[0] is failed


def _results(*rows):
    return [
        {"check_name": n, "severity": s, "status": st, "failing_rows": f} for n, s, st, f in rows
    ]


def test_only_critical_failures_stop_the_run():
    raise_on_critical(_results(("w", "warning", "failed", 3), ("c", "critical", "passed", 0)))
    with pytest.raises(DataQualityError, match="c1 \\(failed, 2\\)"):
        raise_on_critical(_results(("c1", "critical", "failed", 2)))
    with pytest.raises(DataQualityError, match="error"):
        raise_on_critical(_results(("c2", "critical", "error", None)))


@pytest.fixture
def views(spark):
    spark.createDataFrame(
        [("T1", date(2026, 12, 10)), ("T2", date(2026, 12, 11)), ("T3", date(2026, 12, 3))],
        "txn_id STRING, business_date DATE",
    ).createOrReplaceTempView("dq_tx")
    spark.createDataFrame(
        [(date(2026, 12, 13), "T1", "matched"), (date(2026, 12, 13), "T9", "duplicate")],
        "as_of_date DATE, txn_id STRING, break_type STRING",
    ).createOrReplaceTempView("dq_res")
    tables = {"silver.transactions": "dq_tx", "gold.fact_recon_result": "dq_res"}
    return tables, run_dates(load_config("dev"), date(2026, 12, 13), date(2026, 12, 13))


def test_balance_checks_find_dropped_and_extra_rows(spark, views):
    tables, dates = views
    checks = {c.name: c for c in load_checks(DQ)}
    dropped = evaluate(spark, checks["recon_every_payment_has_a_result"], tables, dates)
    extra = evaluate(spark, checks["recon_every_result_has_a_payment"], tables, dates)
    # T2 is in the window with no result; T3 is outside it; T9 has no payment
    assert (dropped["failing_rows"], dropped["sample"]) == (1, "T2")
    assert (extra["failing_rows"], extra["sample"]) == (1, "T9")


def test_unique_sample_shows_the_whole_key(spark, views):
    tables, dates = views
    spark.sql("SELECT * FROM dq_res UNION ALL SELECT * FROM dq_res").createOrReplaceTempView(
        "dq_dup"
    )
    check = Check(name="u", type="unique", severity="critical", table="gold.fact_recon_result",
                  columns=("as_of_date", "txn_id"))  # fmt: skip
    out = evaluate(spark, check, {**tables, "gold.fact_recon_result": "dq_dup"}, dates)
    assert out["failing_rows"] == 2 and "2026-12-13|T1" in out["sample"]


def test_row_count_change_reads_yesterday_against_the_week_before(spark, views):
    _, dates = views  # as_of 13 Dec: yesterday is 12 Dec, history 5 to 11 Dec
    rows = [(f"T{d}-{i}", date(2026, 12, d)) for d in range(5, 12) for i in range(4)]
    rows += [("Y1", date(2026, 12, 12))]  # 1 payment yesterday against 4 a day
    spark.createDataFrame(rows, "txn_id STRING, business_date DATE").createOrReplaceTempView("dq_v")
    check = Check(
        name="v",
        type="row_count_change",
        severity="warning",
        table="silver.transactions",
        date_column="business_date",
        max_change=0.5,
    )
    out = evaluate(spark, check, {"silver.transactions": "dq_v"}, dates)
    assert (out["observed"], out["failing_rows"]) == (1, 1)
    assert out["expected"] == "2 to 6 (avg 4)"
