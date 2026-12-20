"""The dashboard is a JSON file nobody compiles, so a renamed column would only show
up as a broken chart. These tests run its queries against the real view logic."""

import json
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path

import pytest
import yaml

from recon.quality.serving import breaks_select, status_select
from recon.reconcile.classify import OUTCOMES
from recon.reconcile.gold import DDL, break_type_rows
from recon.utils.config import load_config

ROOT = Path(__file__).resolve().parents[2]
DASH = json.loads((ROOT / "dashboards" / "payflow_recon.lvdash.json").read_text(encoding="utf-8"))
QUERIES = {d["name"]: "".join(d["queryLines"]) for d in DASH["datasets"]}
WIDGETS = [w["widget"] for p in DASH["pages"] for w in p["layout"]]


@pytest.fixture
def views(spark):
    schema = DDL["fact_recon_result"].replace(" NOT NULL", "")
    fact = spark.createDataFrame([], schema)
    row = {c: None for c in fact.columns} | {
        "as_of_date": date(2026, 12, 13), "txn_id": "T1", "business_date": date(2026, 12, 10),
        "merchant_sk": 1, "merchant_id": "M1", "break_type": "amount_mismatch",
        "ledger_amount_inr": Decimal("10.00"), "amount_diff": Decimal("-1.00"),
        "received_count": 1, "is_final": False,
    }  # fmt: skip
    spark.createDataFrame([row], schema).selectExpr(
        "*", "DATE'2026-12-13' AS published_through"
    ).createOrReplaceTempView("ds_published")
    break_type_rows(spark).createOrReplaceTempView("ds_types")
    spark.sql("SELECT 1L AS merchant_sk, 'Shop' AS merchant_name").createOrReplaceTempView("ds_m")
    spark.createDataFrame(
        [(date(2026, 12, 13), "r", "k", "critical", "passed", datetime(2026, 12, 13, 7))],
        "as_of_date DATE, run_id STRING, check_name STRING, severity STRING, status STRING, "
        "checked_at TIMESTAMP",
    ).createOrReplaceTempView("ds_dq")
    spark.sql(breaks_select("ds_published", "ds_types", "ds_m")).createOrReplaceTempView(
        "recon_breaks"
    )
    spark.sql(status_select("ds_dq")).createOrReplaceTempView("recon_status")


def test_every_chart_query_runs(spark, views):
    results = {name: spark.sql(sql) for name, sql in QUERIES.items()}
    for w in (w for w in WIDGETS if "queries" in w):
        for q in w["queries"]:
            fields = q["query"]["fields"]
            exprs = [f"{f['expression']} AS `{f['name']}`" for f in fields]
            df = results[q["query"]["datasetName"]]
            if q["query"]["disaggregated"]:
                out = df.selectExpr(*exprs)
            else:
                df.createOrReplaceTempView("ds")
                out = spark.sql(f"SELECT {', '.join(exprs)} FROM ds GROUP BY ALL")
            assert out.count() == 1, w["name"]


def test_every_chart_shows_only_fields_it_queries():
    def names(node):
        if isinstance(node, dict):
            yield from ([node["fieldName"]] if "fieldName" in node else [])
            for v in node.values():
                yield from names(v)
        elif isinstance(node, list):
            for v in node:
                yield from names(v)

    for w in (w for w in WIDGETS if "queries" in w):
        queried = {f["name"] for q in w["queries"] for f in q["query"]["fields"]}
        assert set(names(w["spec"])) == queried, w["name"]


def test_queries_name_no_catalog_or_unpublished_table():
    for sql in QUERIES.values():
        assert "payflow_" not in sql
        assert "recon_latest" not in sql and "fact_recon_result" not in sql


def test_every_break_type_has_a_fixed_colour():
    chart = next(w for w in WIDGETS if w["name"] == "breaks_per_day")
    mapped = {m["value"] for m in chart["spec"]["encodings"]["color"]["scale"]["mappings"]}
    assert mapped == {o.label for o in OUTCOMES if o.is_break}


def test_viewers_use_their_own_permissions():
    res = yaml.safe_load((ROOT / "resources" / "dashboard.yml").read_text(encoding="utf-8"))
    dash = res["resources"]["dashboards"]["payflow_recon"]
    assert dash["embed_credentials"] is False


@pytest.mark.parametrize("env", ["dev", "prod"])
def test_dashboard_group_matches_the_gold_grants(env):
    bundle = yaml.safe_load((ROOT / "databricks.yml").read_text(encoding="utf-8"))
    group = bundle["targets"][env]["variables"]["analysts_group"]
    assert group == load_config(env)["governance"]["analysts_group"]
