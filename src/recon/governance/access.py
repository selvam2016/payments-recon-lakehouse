"""Who can read what: grants, column masks and PII tags, applied as code.

Two layers. Analysts only get gold, so they can't open silver at all. The masks
are for everyone who gets silver access later (a new engineer, a support user):
they see masked values unless they're in the engineers group.

Every statement can run again without changing anything, so the job is safe to
rerun after a deploy or when a table has been recreated.
"""

import re
from collections.abc import Iterable

from pyspark.sql import SparkSession

from recon.ingestion.sources import SOURCES
from recon.utils.config import table_name

# The value a reader outside the engineers group gets. Plain CASE expressions on
# purpose: Delta MERGE refuses tables whose mask has aggregates or nested
# policies. The bank account keeps its last 4 digits, so gold.dim_merchant
# (which shows right(bank_account, 4)) gives the same answer masked or not.
MASKS = {
    "bank_account": ("mask_bank_account", "concat('XXXX', right(value, 4))"),
    "card_last4": ("mask_card_last4", "'****'"),
}

MASKED_COLUMNS = (("dim_merchant", "bank_account"), ("transactions", "card_last4"))

# Bronze is tagged but not masked: nobody outside engineering gets a grant on it,
# and silver streams from it, so a mask there is a risk to the load for no gain.
TAGGED_BRONZE = (("merchants", "bank_account"), ("gateway", "card_last4"))

# Group names go into SQL text, so only allow plain ones
GROUP_NAME = re.compile(r"[A-Za-z0-9_]+")


class GovernanceError(RuntimeError):
    """The access rules can't be applied safely, or don't hold after applying."""


def group(cfg: dict, role: str) -> str:
    name = cfg["governance"][f"{role}_group"]
    if not GROUP_NAME.fullmatch(name):
        raise ValueError(f"bad group name for {role}: {name!r}")
    return name


def mask_function_sql(cfg: dict, column: str) -> str:
    function, masked = MASKS[column]
    return (
        f"CREATE OR REPLACE FUNCTION {table_name(cfg, 'silver', function)}(value STRING) "
        f"RETURNS STRING RETURN CASE "
        f"WHEN is_account_group_member('{group(cfg, 'engineers')}') THEN value "
        f"ELSE {masked} END"
    )


def mask_statements(cfg: dict) -> list[str]:
    functions = [mask_function_sql(cfg, column) for column in MASKS]
    masks = [
        f"ALTER TABLE {table_name(cfg, 'silver', table)} ALTER COLUMN {column} "
        f"SET MASK {table_name(cfg, 'silver', MASKS[column][0])}"
        for table, column in MASKED_COLUMNS
    ]
    return functions + masks


def tag_statements(cfg: dict) -> list[str]:
    columns = [(table_name(cfg, "silver", t), c) for t, c in MASKED_COLUMNS]
    columns += [(table_name(cfg, "bronze", SOURCES[s].table), c) for s, c in TAGGED_BRONZE]
    return [f"ALTER TABLE {t} ALTER COLUMN {c} SET TAGS ('pii' = '{c}')" for t, c in columns]


def grant_statements(cfg: dict) -> list[str]:
    """Read access to gold and nothing else. The USE privileges only let analysts
    reach the schema; SELECT on the schema covers tables added to gold later."""
    analysts = f"`{group(cfg, 'analysts')}`"
    gold = f"{cfg['catalog']}.{cfg['schemas']['gold']}"
    return [
        f"GRANT USE CATALOG ON CATALOG {cfg['catalog']} TO {analysts}",
        f"GRANT USE SCHEMA ON SCHEMA {gold} TO {analysts}",
        f"GRANT SELECT ON SCHEMA {gold} TO {analysts}",
    ]


# Held outside gold without giving access to any data. SHOW GRANTS also lists what
# comes from elsewhere: USE CATALOG is inherited by every schema, and Unity Catalog
# gives all account users BROWSE on a catalog created in the UI. BROWSE shows that
# a table exists (names, comments, tags), never its rows.
NO_DATA_ACCESS = {"USE CATALOG", "BROWSE"}


def extra_privileges(grants: Iterable[tuple[str, str]]) -> list[str]:
    """Privileges that go beyond reading gold, from (action, object) pairs held
    outside the gold schema."""
    return sorted(
        {
            f"{action} on {obj}"
            for action, obj in grants
            if action.replace("_", " ") not in NO_DATA_ACCESS
        }
    )


def check_engineer(spark: SparkSession, cfg: dict) -> None:
    """Stop before adding a mask that would hide real values from the pipeline."""
    engineers = group(cfg, "engineers")
    if not spark.sql(f"SELECT is_account_group_member('{engineers}') AS ok").first().ok:
        raise GovernanceError(
            f"the user running this job isn't in the account group {engineers}; nothing was changed"
        )


def check_analysts_only_have_gold(spark: SparkSession, cfg: dict) -> None:
    """A grant made by hand in the UI would widen access without touching the
    code, so I look at what analysts hold now, not only at what I granted."""
    analysts = group(cfg, "analysts")
    places = [f"CATALOG {cfg['catalog']}"]
    places += [
        f"SCHEMA {cfg['catalog']}.{schema}"
        for layer, schema in cfg["schemas"].items()
        if layer != "gold"
    ]
    found = []
    for place in places:
        rows = spark.sql(f"SHOW GRANTS `{analysts}` ON {place}").collect()
        found += [(r["ActionType"], place) for r in rows]
    extra = extra_privileges(found)
    if extra:
        raise GovernanceError(f"{analysts} can do more than read gold: {'; '.join(extra)}")


def apply_governance(spark: SparkSession, cfg: dict) -> dict:
    check_engineer(spark, cfg)
    statements = mask_statements(cfg) + tag_statements(cfg) + grant_statements(cfg)
    for statement in statements:
        print(statement)
        spark.sql(statement)
    check_analysts_only_have_gold(spark, cfg)
    return {"rows_in": len(statements), "rows_out": len(statements)}
