"""Auto Loader helpers shared by every bronze job.

Auto Loader keeps a checkpoint of which files it has already read, so a rerun
picks up only new files. With availableNow it reads what is there, writes it and
stops, so the job behaves like a batch and no compute stays on.
"""

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.streaming import StreamingQuery


def read_landing(spark: SparkSession, path: str, file_format: str, schema_path: str) -> DataFrame:
    """Stream new files from a landing folder.

    schema_path is where Auto Loader stores the inferred schema between runs, so a
    new column mid-month is detected instead of silently dropped.
    """
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", file_format)
        .option("cloudFiles.schemaLocation", schema_path)
        .option("cloudFiles.inferColumnTypes", "true")
        .load(path)
    )


def add_ingest_metadata(df: DataFrame) -> DataFrame:
    """Add the source file and load time to every row.

    Bronze keeps data as received; these two columns are how I trace a bad row
    back to the exact file and run that brought it in.
    """
    return df.select(
        "*",
        F.col("_metadata.file_path").alias("_source_file"),
        F.current_timestamp().alias("_ingested_at"),
    )


def write_available_now(df: DataFrame, table: str, checkpoint: str) -> StreamingQuery:
    """Append to a Delta table, process every file waiting, then stop."""
    query = (
        df.writeStream.option("checkpointLocation", checkpoint)
        .trigger(availableNow=True)
        .toTable(table)
    )
    query.awaitTermination()
    return query
