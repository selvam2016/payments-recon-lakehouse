"""Bank settlement lines -> one row per settlement_id."""

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from recon.ingestion.bronze import REASON

SETTLEMENT_COLUMNS = (
    "settlement_id",
    "txn_id",
    "merchant_id",
    "txn_date",
    "settlement_date",
    "settled_amount",
    "settlement_currency",
    "original_amount",
    "original_currency",
    "fx_rate",
    "bank_ref",
    "received_date",
    "_source_file",
    "_ingested_at",
)


def latest_settlement_lines(df: DataFrame) -> DataFrame:
    """Typed settlement lines, one per settlement_id, with the day the bank delivered them.

    If the bank sends a corrected file, the line loaded last wins. received_date
    comes from the landing folder (settlement/received=2026-12-13/...): the file's
    own settlement_date is always the next day, so the folder is the only record
    of a file that came late.
    """
    latest = Window.partitionBy("settlement_id").orderBy(
        F.col("_ingested_at").desc(), F.col("_source_file").desc()
    )
    received = F.regexp_extract("_source_file", r"/received=(\d{4}-\d{2}-\d{2})/", 1)
    return (
        df.filter(F.col(REASON).isNull())
        .withColumn("settlement_currency", F.upper(F.trim("settlement_currency")))
        .withColumn("original_currency", F.upper(F.trim("original_currency")))
        # null, not a failed job, for a file outside a received= folder
        .withColumn("received_date", F.when(received != "", F.to_date(received)))
        .withColumn("_rn", F.row_number().over(latest))
        .filter("_rn = 1")
        .select(*SETTLEMENT_COLUMNS)
    )
