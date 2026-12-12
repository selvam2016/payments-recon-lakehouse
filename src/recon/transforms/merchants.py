"""Daily merchant snapshots -> rows ready for the SCD2 merge into dim_merchant."""

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from recon.ingestion.bronze import REASON

# A change in any of these opens a new version. updated_at isn't tracked: it only
# says the source touched the row, which the hash already tells me.
TRACKED = ("merchant_name", "mcc", "city", "bank_account", "ifsc")

SNAPSHOT_COLUMNS = ("merchant_id", *TRACKED, "row_hash", "snapshot_date", "_source_file")


def row_hash(*cols: str):
    """One value that changes when any tracked column changes.

    The separator stops ("ab", "c") and ("a", "bc") hashing the same, and the
    marker stops a null and an empty string hashing the same.
    """
    parts = [F.coalesce(F.col(c).cast("string"), F.lit("<null>")) for c in cols]
    return F.sha2(F.concat_ws("||", *parts), 256)


def merchant_snapshots(df: DataFrame) -> DataFrame:
    """One row per merchant per snapshot date, with its hash.

    The snapshot date comes from the file name (merchants_2026-12-04.csv); the
    file is the merchant list as it stood at the end of that day.
    """
    date_text = F.regexp_extract("_source_file", r"merchants_(\d{4}-\d{2}-\d{2})\.csv$", 1)
    latest = Window.partitionBy("merchant_id", "snapshot_date").orderBy(
        F.col("_ingested_at").desc()
    )
    trimmed = [F.trim(c).alias(c) for c in TRACKED]
    return (
        df.filter(F.col(REASON).isNull())
        .select(
            F.trim("merchant_id").alias("merchant_id"),
            *trimmed,
            F.to_date(date_text).alias("snapshot_date"),
            "_source_file",
            "_ingested_at",
        )
        .withColumn("row_hash", row_hash(*TRACKED))
        .withColumn("_rn", F.row_number().over(latest))
        .filter("_rn = 1")
        .select(*SNAPSHOT_COLUMNS)
    )
