"""Masks and grants only exist in Unity Catalog, so local Spark can't run them.
These tests cover what I can get wrong before that: which columns are covered,
which schemas are granted, and that the job stops before doing harm."""

import re
from types import SimpleNamespace

import pytest

from recon.governance import access
from recon.ingestion.sources import SOURCES
from recon.reconcile.gold import DDL as GOLD_DDL
from recon.transforms.silver import DDL as SILVER_DDL
from recon.utils.config import load_config

ENVS = ["dev", "prod"]


class FakeSpark:
    def __init__(self, engineer=True, grants=None):
        self.engineer, self.grants, self.statements = engineer, grants or {}, []

    def sql(self, statement):
        self.statements.append(statement)
        if "is_account_group_member" in statement and statement.startswith("SELECT"):
            return SimpleNamespace(first=lambda: SimpleNamespace(ok=self.engineer))
        rows = []
        if statement.startswith("SHOW GRANTS"):
            place = statement.split(" ON ")[1]
            rows = [{"ActionType": a} for a in self.grants.get(place, [])]
        return SimpleNamespace(collect=lambda: rows)

    def changes(self):
        return [s for s in self.statements if s.startswith(("CREATE", "ALTER", "GRANT"))]


def test_every_sensitive_silver_column_is_masked():
    # a new silver table carrying one of these columns fails here until it's masked
    found = {
        (table, column)
        for table, ddl in SILVER_DDL.items()
        for column in access.MASKS
        if re.search(rf"\b{column}\b", ddl)
    }
    assert found == set(access.MASKED_COLUMNS)


def test_no_raw_sensitive_column_in_gold_tables():
    for column in access.MASKS:
        assert not any(re.search(rf"\b{column}\b", ddl) for ddl in GOLD_DDL.values())


def test_tagged_bronze_columns_exist():
    for source, column in access.TAGGED_BRONZE:
        assert column in SOURCES[source].schema_hints


def test_masks_show_real_values_only_to_engineers():
    sql = access.mask_function_sql(load_config("prod"), "bank_account")
    assert "WHEN is_account_group_member('payflow_engineers') THEN value ELSE" in sql


@pytest.mark.parametrize(
    "column,value,expected",
    [
        ("bank_account", "123456789012", "XXXX9012"),
        ("bank_account", None, None),
        ("card_last4", "0042", "****"),
    ],
)
def test_masked_values(spark, column, value, expected):
    df = spark.createDataFrame([(value,)], "value STRING")
    assert df.selectExpr(f"{access.MASKS[column][1]} AS v").first().v == expected


def test_gold_view_shows_the_same_account_masked_or_not(spark):
    # gold takes the last 4 characters again, on top of the mask
    df = spark.createDataFrame([("123456789012",)], "value STRING")
    masked = access.MASKS["bank_account"][1]
    row = df.selectExpr("right(value, 4) AS raw", f"right({masked}, 4) AS masked").first()
    assert row.raw == row.masked


@pytest.mark.parametrize("env", ENVS)
def test_analysts_are_granted_gold_only(env):
    catalog = load_config(env)["catalog"]
    targets = {
        s.split(" ON ")[1].split(" TO ")[0] for s in access.grant_statements(load_config(env))
    }
    assert targets == {f"CATALOG {catalog}", f"SCHEMA {catalog}.gold"}


def test_dev_and_prod_analysts_are_different_groups():
    dev, prod = load_config("dev"), load_config("prod")
    assert access.group(dev, "analysts") != access.group(prod, "analysts")


def test_stops_before_any_change_when_the_runner_is_not_an_engineer():
    spark = FakeSpark(engineer=False)
    with pytest.raises(access.GovernanceError, match="nothing was changed"):
        access.apply_governance(spark, load_config("dev"))
    assert spark.changes() == []


def test_runs_every_statement_and_passes_when_analysts_only_have_gold():
    # what dev really returned: BROWSE comes from "account users"
    no_data = ["USE CATALOG", "BROWSE"]
    spark = FakeSpark(grants={"CATALOG payflow_dev": no_data, "SCHEMA payflow_dev.silver": no_data})
    counts = access.apply_governance(spark, load_config("dev"))
    assert counts["rows_out"] == len(spark.changes())


def test_a_grant_outside_gold_fails_the_job():
    spark = FakeSpark(grants={"SCHEMA payflow_dev.silver": ["BROWSE", "SELECT"]})
    with pytest.raises(access.GovernanceError, match="gold: SELECT on SCHEMA payflow_dev.silver"):
        access.apply_governance(spark, load_config("dev"))


def test_group_names_that_could_break_the_sql_are_refused():
    cfg = {"governance": {"analysts_group": "a` TO `b"}}
    with pytest.raises(ValueError, match="bad group name"):
        access.group(cfg, "analysts")
