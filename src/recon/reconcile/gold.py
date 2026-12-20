"""Gold: a small star schema finance can query, and one recon result set per run.

A run has an as-of date and only rewrites rows inside its own window, so every
write here is bounded: replaceWhere on the window for the facts, replaceWhere on
the as-of date for the recon results, MERGE for the two small dimensions. Running
the same as-of date twice leaves the tables exactly as one run would.
"""

from datetime import date, timedelta

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from recon.reconcile.classify import OUTCOMES, classify, recon_window
from recon.utils.config import table_name

AUDIT = "_run_id STRING, _updated_at TIMESTAMP"

DDL = {
    "dim_date": """
        date_key INT NOT NULL COMMENT 'yyyymmdd', date DATE NOT NULL,
        day_name STRING, day_of_month INT, month INT, month_name STRING, quarter INT,
        year INT, fiscal_year STRING COMMENT 'Indian fiscal year, April to March',
        is_weekend BOOLEAN""",
    "dim_break_type": """
        break_type STRING NOT NULL, label STRING, is_break BOOLEAN,
        rule_order INT COMMENT 'first matching rule wins', description STRING""",
    "fact_transaction": f"""
        txn_id STRING NOT NULL, date_key INT, merchant_sk BIGINT, merchant_id STRING,
        business_date DATE, event_ts TIMESTAMP, amount DECIMAL(12,2), currency STRING,
        card_network STRING, channel STRING, status STRING, received_count INT, {AUDIT}""",
    "fact_settlement": f"""
        settlement_id STRING NOT NULL, txn_id STRING, date_key INT, merchant_sk BIGINT,
        merchant_id STRING, txn_date DATE, settlement_date DATE, received_date DATE,
        settled_amount DECIMAL(12,2), original_amount DECIMAL(12,2),
        original_currency STRING, fx_rate DECIMAL(12,4), {AUDIT}""",
    "fact_recon_result": f"""
        as_of_date DATE NOT NULL COMMENT 'the day this recon run was for',
        txn_id STRING NOT NULL, business_date DATE, date_key INT, merchant_sk BIGINT,
        merchant_id STRING, break_type STRING,
        is_final BOOLEAN COMMENT 'last run that re-checks this day; outcome cannot change',
        gateway_amount DECIMAL(12,2), gateway_currency STRING, received_count INT,
        ledger_amount_inr DECIMAL(12,2),
        ledger_entry_count INT COMMENT 'live ledger entries; >1 = double booking not deleted yet',
        settled_amount DECIMAL(12,2), amount_diff DECIMAL(13,2), settlement_id STRING,
        settlement_lines INT, settlement_received_date DATE,
        days_late INT COMMENT 'days after D+1 the bank line arrived', {AUDIT}""",
}

GRAIN = {
    "dim_date": "one row per calendar day",
    "dim_break_type": "one row per recon outcome",
    "fact_transaction": "one row per gateway transaction (txn_id)",
    "fact_settlement": "one row per bank settlement line (settlement_id)",
    "fact_recon_result": "one row per transaction per business date per recon run (as_of_date)",
}


def create_table_sql(target: str, name: str) -> str:
    return (
        f"CREATE TABLE IF NOT EXISTS {target} ({DDL[name]}) USING DELTA "
        f"COMMENT 'Grain: {GRAIN[name]}'"
    )


def dim_merchant_view_sql(cfg: dict) -> str:
    # A view, not a copy: silver already keeps the SCD2 history, and a copy is one
    # more thing to keep in step. Bank account masked; finance only needs the end.
    return f"""
        CREATE OR REPLACE VIEW {table_name(cfg, "gold", "dim_merchant")}
        COMMENT 'Grain: one row per merchant per version (SCD2), from silver.dim_merchant'
        AS SELECT merchant_sk, merchant_id, merchant_name, mcc, city,
               concat('XXXX', right(bank_account, 4)) AS bank_account_masked, ifsc,
               valid_from, valid_to, is_current
        FROM {table_name(cfg, "silver", "dim_merchant")}"""


def recon_latest_view_sql(cfg: dict) -> str:
    """Each transaction's outcome from the most recent run that checked it.

    For engineers: it includes days that failed their checks, so the dashboard reads
    recon_published instead. History stays in fact_recon_result, so I can still see
    that a payment was missing on the 12th and late settled on the 13th.
    """
    cols = ", ".join(c for c in DDL_COLUMNS["fact_recon_result"])
    return f"""
        CREATE OR REPLACE VIEW {table_name(cfg, "gold", "recon_latest")}
        COMMENT 'Grain: one row per transaction, outcome from its latest recon run'
        AS SELECT {cols} FROM (
            SELECT *, row_number() OVER (PARTITION BY txn_id ORDER BY as_of_date DESC) AS rn
            FROM {table_name(cfg, "gold", "fact_recon_result")}
        ) WHERE rn = 1"""


def _columns(ddl: str) -> tuple[str, ...]:
    """Column names from a DDL string (the first word of each definition)."""
    out, depth, quoted, current = [], 0, False, ""
    for ch in ddl:
        quoted ^= ch == "'"
        depth += ch == "(" and not quoted
        depth -= ch == ")" and not quoted
        if ch == "," and depth == 0 and not quoted:
            out.append(current)
            current = ""
        else:
            current += ch
    out.append(current)
    return tuple(part.split()[0] for part in out if part.strip())


DDL_COLUMNS = {name: _columns(ddl) for name, ddl in DDL.items()}


def date_rows(spark: SparkSession, first: date, last: date) -> DataFrame:
    days = (last - first).days
    d = F.col("date")
    return (
        spark.range(days + 1)
        .select(F.date_add(F.lit(first), F.col("id").cast("int")).alias("date"))
        .select(
            F.date_format(d, "yyyyMMdd").cast("int").alias("date_key"),
            d,
            F.date_format(d, "EEEE").alias("day_name"),
            F.dayofmonth(d).alias("day_of_month"),
            F.month(d).alias("month"),
            F.date_format(d, "MMMM").alias("month_name"),
            F.quarter(d).alias("quarter"),
            F.year(d).alias("year"),
            F.when(
                F.month(d) >= 4,
                F.concat(F.lit("FY"), F.year(d), F.lit("-"), (F.year(d) + 1) % 100),
            )
            .otherwise(F.concat(F.lit("FY"), F.year(d) - 1, F.lit("-"), F.year(d) % 100))
            .alias("fiscal_year"),
            F.dayofweek(d).isin(1, 7).alias("is_weekend"),
        )
    )


def break_type_rows(spark: SparkSession) -> DataFrame:
    rows = [(o.code, o.label, o.is_break, i, o.description) for i, o in enumerate(OUTCOMES, 1)]
    return spark.createDataFrame(rows, DDL["dim_break_type"].replace(" NOT NULL", ""))


def _merge_dim(spark: SparkSession, df: DataFrame, target: str, key: str) -> None:
    df.createOrReplaceTempView("src_dim")
    cols = [c for c in df.columns if c != key]
    changed = " OR ".join(f"NOT (t.{c} <=> s.{c})" for c in cols)
    spark.sql(f"""
        MERGE INTO {target} t USING src_dim s ON t.{key} = s.{key}
        WHEN MATCHED AND ({changed}) THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *""")


def with_keys(df: DataFrame, merchants: DataFrame, date_col: str) -> DataFrame:
    """Add date_key and the merchant version that was valid on that date.

    Joining on the date range, not is_current, is the point of SCD2: a payment from
    before a bank account change keeps pointing at the old account.
    """
    m = merchants.select(
        F.col("merchant_id").alias("_m_id"), "merchant_sk", "valid_from", "valid_to"
    )
    cond = (
        (F.col("merchant_id") == F.col("_m_id"))
        & (F.col(date_col) >= F.col("valid_from"))
        & (F.col(date_col) < F.col("valid_to"))
    )
    return (
        df.join(m, cond, "left")
        .drop("_m_id", "valid_from", "valid_to")
        .withColumn("date_key", F.date_format(date_col, "yyyyMMdd").cast("int"))
    )


def _stamp(df: DataFrame, run_id: str) -> DataFrame:
    return df.withColumn("_run_id", F.lit(run_id)).withColumn("_updated_at", F.current_timestamp())


def _replace(df: DataFrame, target: str, name: str, where: str) -> int:
    """Overwrite only the rows matching where. Columns in table order, so a
    reordered select can never write a value into the wrong column."""
    out = df.select(*DDL_COLUMNS[name])
    out.write.format("delta").mode("overwrite").option("replaceWhere", where).saveAsTable(target)
    return out.count()


def ensure_tables(spark: SparkSession, cfg: dict) -> None:
    for name in DDL:
        spark.sql(create_table_sql(table_name(cfg, "gold", name), name))
    spark.sql(dim_merchant_view_sql(cfg))
    spark.sql(recon_latest_view_sql(cfg))


def run_recon(spark: SparkSession, cfg: dict, as_of: date, run_id: str) -> dict:
    """One recon run: refresh the window's facts, then write this run's results."""
    grace = int(cfg["recon"]["settlement_grace_days"])
    tz = cfg["recon"]["business_timezone"]
    first, last = recon_window(as_of, grace)
    gold = {name: table_name(cfg, "gold", name) for name in DDL}
    silver = {name: spark.table(table_name(cfg, "silver", name)) for name in
              ("transactions", "settlement", "ledger", "dim_merchant")}  # fmt: skip
    ensure_tables(spark, cfg)

    _merge_dim(spark, date_rows(spark, first, as_of), gold["dim_date"], "date_key")
    _merge_dim(spark, break_type_rows(spark), gold["dim_break_type"], "break_type")

    window = f"BETWEEN DATE'{first}' AND DATE'{last}'"
    txns = silver["transactions"].filter(F.col("business_date").between(first, last))
    _replace(
        _stamp(with_keys(txns, silver["dim_merchant"], "business_date"), run_id),
        gold["fact_transaction"],
        "fact_transaction",
        f"business_date {window}",
    )
    # The facts hold what silver has now. Only the recon result is "as known on
    # the as-of date", so replaying an old date never removes rows a later run added.
    bank = silver["settlement"].filter(F.col("txn_date").between(first, last))
    _replace(
        _stamp(with_keys(bank, silver["dim_merchant"], "txn_date"), run_id),
        gold["fact_settlement"],
        "fact_settlement",
        f"txn_date {window}",
    )

    result = classify(
        silver["transactions"], silver["settlement"], silver["ledger"], as_of, grace, tz
    )
    result = with_keys(result, silver["dim_merchant"], "business_date")
    result = _stamp(
        result.withColumnRenamed("outcome", "break_type").withColumn("as_of_date", F.lit(as_of)),
        run_id,
    )
    rows_out = _replace(
        result, gold["fact_recon_result"], "fact_recon_result", f"as_of_date = DATE'{as_of}'"
    )
    return {"rows_in": txns.count(), "rows_out": rows_out, "rows_quarantined": None}


def as_of_dates(as_of: date, backfill_from: date | None) -> list[date]:
    """The run dates to process, oldest first. A backfill replays one run per day,
    so fact_recon_result gets the same history a daily schedule would have built."""
    if backfill_from is None:
        return [as_of]
    if backfill_from > as_of:
        raise ValueError(f"backfill_from {backfill_from} is after as_of {as_of}")
    return [backfill_from + timedelta(days=i) for i in range((as_of - backfill_from).days + 1)]
