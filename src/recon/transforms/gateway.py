"""Gateway records -> one typed row per transaction.

The gateway resends a payment when it doesn't get an acknowledgement in time, so
one txn_id can arrive two or more times. The copies are identical, so silver keeps
one and records how many arrived; gold uses that count to flag duplicates.
"""

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from recon.ingestion.bronze import REASON

TRANSACTION_COLUMNS = (
    "txn_id",
    "merchant_id",
    "business_date",
    "event_ts",
    "amount",
    "currency",
    "card_network",
    "card_last4",
    "auth_code",
    "status",
    "channel",
    "received_count",
    "_source_file",
    "_ingested_at",
)


def clean_gateway(df: DataFrame) -> DataFrame:
    """Typed gateway records, quarantined rows left out."""
    # channel only exists from the day the gateway added it; before that it's null
    channel = F.col("channel") if "channel" in df.columns else F.lit(None).cast("string")
    return df.filter(F.col(REASON).isNull()).select(
        "txn_id",
        "merchant_id",
        # The gateway sends local IST time with its offset (…T09:36:54+05:30).
        # The business day is the date in that local time, so I take it from the
        # text; converting the timestamp would depend on the session time zone.
        F.to_date(F.substring("event_ts", 1, 10)).alias("business_date"),
        F.to_timestamp("event_ts").alias("event_ts"),
        # minor units to a decimal amount; INR and USD both have 2 decimals
        (F.col("amount_minor").cast("decimal(18,0)") / 100).cast("decimal(12,2)").alias("amount"),
        F.upper(F.trim("currency")).alias("currency"),
        F.upper(F.trim("card_network")).alias("card_network"),
        "card_last4",
        "auth_code",
        F.upper(F.trim("status")).alias("status"),
        channel.alias("channel"),
        "_source_file",
        "_ingested_at",
    )


def one_row_per_txn(clean: DataFrame) -> DataFrame:
    """Keep the first copy received of each transaction and count the copies.

    The copies are byte-identical retries, so which one I keep changes no value;
    the first one received points lineage at the original file.
    """
    first = Window.partitionBy("txn_id").orderBy("_ingested_at", "_source_file")
    return (
        clean.withColumn(
            "received_count", F.count("*").over(Window.partitionBy("txn_id")).cast("int")
        )
        .withColumn("_rn", F.row_number().over(first))
        .filter("_rn = 1")
        .select(*TRANSACTION_COLUMNS)
    )
