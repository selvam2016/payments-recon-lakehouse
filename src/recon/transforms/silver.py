"""Silver: bronze -> clean, deduplicated Delta tables, one MERGE per micro-batch.

Each silver table reads its bronze table as a stream with availableNow: the
checkpoint remembers which bronze rows are done, so a daily run only touches new
rows. Every write is a MERGE with a condition, so replaying a batch (a retry, or a
lost checkpoint) changes nothing.

Inside foreachBatch the code only uses the batch's own session: on serverless the
function runs next to the data, not in my notebook.
"""

from collections.abc import Callable
from dataclasses import dataclass

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from recon.ingestion.bronze import REASON
from recon.ingestion.sources import SOURCES
from recon.transforms.gateway import clean_gateway, one_row_per_txn
from recon.transforms.ledger import last_change_per_entry
from recon.transforms.merchants import TRACKED, merchant_snapshots
from recon.transforms.settlement import latest_settlement_lines
from recon.utils.config import checkpoint_path, table_name

AUDIT = "_run_id STRING, _updated_at TIMESTAMP"

DDL = {
    "transactions": f"""
        txn_id STRING NOT NULL, merchant_id STRING, business_date DATE, event_ts TIMESTAMP,
        amount DECIMAL(12,2) COMMENT 'in the card currency',
        currency STRING, card_network STRING, card_last4 STRING, auth_code STRING,
        status STRING, channel STRING,
        received_count INT COMMENT 'gateway records received for this txn_id; >1 = resent',
        _source_file STRING, _ingested_at TIMESTAMP, {AUDIT}""",
    "settlement": f"""
        settlement_id STRING NOT NULL, txn_id STRING, merchant_id STRING, txn_date DATE,
        settlement_date DATE, settled_amount DECIMAL(12,2), settlement_currency STRING,
        original_amount DECIMAL(12,2), original_currency STRING, fx_rate DECIMAL(12,4),
        bank_ref STRING,
        received_date DATE COMMENT 'day the bank delivered the file (landing folder)',
        _source_file STRING, _ingested_at TIMESTAMP, {AUDIT}""",
    "ledger": f"""
        entry_id STRING NOT NULL, txn_id STRING, merchant_id STRING,
        amount_inr DECIMAL(12,2), original_amount DECIMAL(12,2), original_currency STRING,
        status STRING, booked_at TIMESTAMP, updated_at TIMESTAMP,
        commit_ts TIMESTAMP COMMENT 'commit time of the last change applied',
        is_deleted BOOLEAN COMMENT 'deleted in the source; kept so old changes cannot revive it',
        _source_file STRING, _ingested_at TIMESTAMP, {AUDIT}""",
    "dim_merchant": f"""
        merchant_sk BIGINT NOT NULL COMMENT 'hash of merchant_id and valid_from',
        merchant_id STRING NOT NULL, merchant_name STRING, mcc STRING, city STRING,
        bank_account STRING, ifsc STRING, row_hash STRING,
        valid_from DATE, valid_to DATE COMMENT 'exclusive; 9999-12-31 while current',
        is_current BOOLEAN, _source_file STRING, {AUDIT}""",
}

GRAIN = {
    "transactions": "one row per gateway transaction (txn_id), resent copies collapsed",
    "settlement": "one row per bank settlement line (settlement_id)",
    "ledger": "one row per ledger entry (entry_id), latest state, deletes kept as is_deleted",
    "dim_merchant": "one row per merchant per version (SCD2); one is_current row per merchant",
}


def create_table_sql(target: str, name: str) -> str:
    # Explicit columns instead of letting the first write infer them: a type
    # can't drift because one day's batch happened to look different.
    return (
        f"CREATE TABLE IF NOT EXISTS {target} ({DDL[name]}) USING DELTA "
        f"COMMENT 'Grain: {GRAIN[name]}'"
    )


def _stamp(df: DataFrame, run_id: str) -> DataFrame:
    return df.withColumn("_run_id", F.lit(run_id)).withColumn("_updated_at", F.current_timestamp())


def _view(df: DataFrame, name: str) -> str:
    view = f"src_{name}"
    df.createOrReplaceTempView(view)
    return view


def merge_transactions(batch: DataFrame, target: str, bronze: str, run_id: str) -> None:
    """Recount every transaction this batch touches, from all of bronze.

    A resent copy can land in a later batch than the original. Adding the new
    copies to the stored count would double-count on a replay, so I recount from
    bronze, which makes the count the same however often the batch runs.
    """
    spark = batch.sparkSession
    keys = batch.filter(F.col(REASON).isNull()).select("txn_id").distinct()
    everything = spark.table(bronze).join(keys, "txn_id")
    rows = _stamp(one_row_per_txn(clean_gateway(everything)), run_id)
    src = _view(rows, "transactions")
    spark.sql(f"""
        MERGE INTO {target} t USING {src} s ON t.txn_id = s.txn_id
        WHEN MATCHED AND t.received_count <> s.received_count THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *""")


def merge_settlement(batch: DataFrame, target: str, bronze: str, run_id: str) -> None:
    spark = batch.sparkSession
    src = _view(_stamp(latest_settlement_lines(batch), run_id), "settlement")
    spark.sql(f"""
        MERGE INTO {target} t USING {src} s ON t.settlement_id = s.settlement_id
        WHEN MATCHED AND s._ingested_at > t._ingested_at THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *""")


def merge_ledger(batch: DataFrame, target: str, bronze: str, run_id: str) -> None:
    """Apply the batch's last change per entry, only if it's newer than what's stored.

    The commit_ts condition is what makes order safe: a replayed or late file
    carries older commit timestamps and is ignored for entries already past it.
    """
    spark = batch.sparkSession
    src = _view(_stamp(last_change_per_entry(batch), run_id), "ledger")
    spark.sql(f"""
        MERGE INTO {target} t USING {src} s ON t.entry_id = s.entry_id
        WHEN MATCHED AND s.commit_ts > t.commit_ts THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *""")


def scd2_merge_sql(target: str, src: str) -> str:
    """One snapshot date into dim_merchant, in one atomic MERGE.

    The source is staged twice. Rows keyed by merchant_id find the current
    version: if the hash differs it gets closed, and a merchant with no current
    row gets inserted. Rows with a null key never match, so they insert the new
    version of every merchant that changed. Update-then-insert as two statements
    would leave a merchant with no current row if the second one failed.

    valid_from > current valid_from means an older snapshot replayed later can't
    close a newer version.
    """
    cols = ", ".join(TRACKED)
    s_cols = ", ".join(f"u.{c}" for c in TRACKED)
    return f"""
        MERGE INTO {target} t
        USING (
            SELECT s.merchant_id AS merge_key, s.* FROM {src} s
            UNION ALL
            SELECT NULL AS merge_key, s.* FROM {src} s
            JOIN {target} c ON c.merchant_id = s.merchant_id AND c.is_current
            WHERE c.row_hash <> s.row_hash AND s.snapshot_date > c.valid_from
        ) u
        ON t.merchant_id = u.merge_key AND t.is_current
        WHEN MATCHED AND t.row_hash <> u.row_hash AND u.snapshot_date > t.valid_from THEN
            UPDATE SET is_current = false, valid_to = u.snapshot_date,
                       _run_id = u._run_id, _updated_at = u._updated_at
        WHEN NOT MATCHED THEN INSERT (
            merchant_sk, merchant_id, {cols}, row_hash, valid_from, valid_to, is_current,
            _source_file, _run_id, _updated_at
        ) VALUES (
            xxhash64(u.merchant_id, u.snapshot_date), u.merchant_id, {s_cols}, u.row_hash,
            u.snapshot_date, DATE'9999-12-31', true, u._source_file, u._run_id, u._updated_at
        )"""


def merge_dim_merchant(batch: DataFrame, target: str, bronze: str, run_id: str) -> None:
    """One MERGE per snapshot date, oldest first.

    The first run brings every day's snapshot in one batch. The staged MERGE
    handles one version per merchant at a time, so I apply the days in order.
    """
    spark = batch.sparkSession
    snaps = _stamp(merchant_snapshots(batch), run_id)
    dates = sorted(r.snapshot_date for r in snaps.select("snapshot_date").distinct().collect())
    for day in dates:
        src = _view(snaps.filter(F.col("snapshot_date") == F.lit(day)), "dim_merchant")
        spark.sql(scd2_merge_sql(target, src))


@dataclass(frozen=True)
class SilverSpec:
    source: str  # key in SOURCES: which bronze table feeds it
    merge: Callable[[DataFrame, str, str, str], None]


SILVER: dict[str, SilverSpec] = {
    "transactions": SilverSpec("gateway", merge_transactions),
    "settlement": SilverSpec("settlement", merge_settlement),
    "ledger": SilverSpec("ledger", merge_ledger),
    "dim_merchant": SilverSpec("merchants", merge_dim_merchant),
}


def table_version(spark: SparkSession, target: str) -> int:
    return spark.sql(f"DESCRIBE HISTORY {target} LIMIT 1").first().version


def merge_counts(spark: SparkSession, target: str, after_version: int) -> dict:
    """Rows in and out of this run's MERGEs, from the Delta table history.

    Counted from the history because the foreachBatch function runs away from
    the driver: counters it updates never come back. rows_in = rows offered to
    the MERGE after dedup, rows_out = rows inserted, updated or deleted.
    """
    history = (
        spark.sql(f"DESCRIBE HISTORY {target}")
        .filter((F.col("operation") == "MERGE") & (F.col("version") > after_version))
        .select("operationMetrics")
        .collect()
    )

    def total(*keys: str) -> int:
        return sum(int(h.operationMetrics.get(k) or 0) for h in history for k in keys)

    return {
        "rows_in": total("numSourceRows"),
        "rows_out": total("numTargetRowsInserted", "numTargetRowsUpdated", "numTargetRowsDeleted"),
        "rows_quarantined": None,  # counted once, in bronze
    }


def run_table(spark: SparkSession, cfg: dict, name: str, run_id: str) -> dict:
    """Bring one silver table up to date with its bronze table."""
    spec = SILVER[name]
    target = table_name(cfg, "silver", name)
    bronze = table_name(cfg, "bronze", SOURCES[spec.source].table)
    spark.sql(create_table_sql(target, name))
    # commits after this version are this run's (the job never runs twice at once)
    before = table_version(spark, target)

    def each_batch(batch: DataFrame, batch_id: int) -> None:
        spec.merge(batch, target, bronze, run_id)

    query = (
        spark.readStream.table(bronze)
        .writeStream.foreachBatch(each_batch)
        .option("checkpointLocation", checkpoint_path(cfg, f"silver_{name}"))
        .trigger(availableNow=True)
        .start()
    )
    query.awaitTermination()
    return merge_counts(spark, target, before)
