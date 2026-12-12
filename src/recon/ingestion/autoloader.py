"""Auto Loader helpers shared by every bronze job.

Auto Loader keeps a checkpoint of which files it has already read, so a rerun
picks up only new files. With availableNow it reads what is there, writes it and
stops, so the job behaves like a batch and no compute stays on.
"""

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.streaming import StreamingQuery


def read_landing(
    spark: SparkSession,
    path: str,
    file_format: str,
    schema_path: str,
    schema_hints: str = "",
    options: dict[str, str] | None = None,
) -> DataFrame:
    """Stream new files from a landing folder (subfolders included).

    schema_path is where Auto Loader stores the inferred schema between runs, so a
    new column mid-month is detected instead of silently dropped. Values that
    don't fit the schema go to _rescued_data instead of being lost.
    """
    reader = (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", file_format)
        .option("cloudFiles.schemaLocation", schema_path)
        .option("cloudFiles.inferColumnTypes", "true")
        # new column -> the stream stops once, records it, and the retry picks it up
        .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
    )
    if schema_hints:
        reader = reader.option("cloudFiles.schemaHints", schema_hints)
    for key, value in (options or {}).items():
        reader = reader.option(key, value)
    return reader.load(path)


def add_ingest_metadata(df: DataFrame, run_id: str | None = None) -> DataFrame:
    """Add the source file, load time and (for jobs) the job run id to every row.

    Bronze keeps data as received; these columns are how I trace a bad row back
    to the exact file and the exact job run that brought it in.
    """
    cols = [
        F.col("_metadata.file_path").alias("_source_file"),
        F.current_timestamp().alias("_ingested_at"),
    ]
    if run_id is not None:
        cols.append(F.lit(run_id).alias("_run_id"))
    return df.select("*", *cols)


def write_available_now(
    df: DataFrame, table: str, checkpoint: str, merge_schema: bool = False
) -> StreamingQuery:
    """Append to a Delta table, process every file waiting, then stop.

    merge_schema lets the Delta table take a new column when the source adds one.
    """
    writer = df.writeStream.option("checkpointLocation", checkpoint).trigger(availableNow=True)
    if merge_schema:
        writer = writer.option("mergeSchema", "true")
    query = writer.toTable(table)
    query.awaitTermination()
    return query
