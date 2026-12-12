"""Ledger change rows (Op I/U/D) -> the latest state of each ledger entry.

One change file can hold several changes to the same entry (booked, corrected,
posted). A MERGE fails with "multiple source rows matched" if two source rows hit
one target row, and it couldn't know their order anyway, so I reduce each batch to
the last change per entry first, by commit_ts.
"""

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from recon.ingestion.bronze import REASON

LEDGER_COLUMNS = (
    "entry_id",
    "txn_id",
    "merchant_id",
    "amount_inr",
    "original_amount",
    "original_currency",
    "status",
    "booked_at",
    "updated_at",
    "commit_ts",
    "is_deleted",
    "_source_file",
    "_ingested_at",
)


# Same entry, same commit_ts: an insert, update and delete can't really share a
# timestamp, but if they ever do, the later operation in a transaction wins.
def op_order():
    return F.when(F.col("Op") == "D", 3).when(F.col("Op") == "U", 2).otherwise(1)


def last_change_per_entry(df: DataFrame) -> DataFrame:
    """The last change per entry_id in this batch.

    A delete becomes a row with is_deleted = true instead of disappearing. That
    tombstone keeps its commit_ts, so an older insert arriving late can't bring
    the entry back.
    """
    last = Window.partitionBy("entry_id").orderBy(
        F.col("commit_ts").desc(), op_order().desc(), F.col("_source_file").desc()
    )
    return (
        df.filter(F.col(REASON).isNull())
        .withColumn("is_deleted", F.col("Op") == "D")
        .withColumn("_rn", F.row_number().over(last))
        .filter("_rn = 1")
        .select(*LEDGER_COLUMNS)
    )
