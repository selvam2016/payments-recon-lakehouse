"""Bronze: every landing file into a Delta table exactly as received, plus ingest
metadata and a quarantine reason for rows that can't be used.

Bad rows stay in bronze (it's the record of what arrived) and silver skips them.
The bronze.quarantine view lists them across all sources in one place.
"""

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

from recon.ingestion.autoloader import add_ingest_metadata, read_landing, write_available_now
from recon.ingestion.sources import SOURCES, SourceSpec
from recon.utils.config import checkpoint_path, landing_path, table_name

RESCUED = "_rescued_data"
REASON = "_quarantine_reason"


def quarantine_reason(df: DataFrame, spec: SourceSpec) -> Column:
    """Comma-separated list of every check a row fails, or null if it passes.

    All failures, not just the first: one look at the quarantine tells me
    everything wrong with a row.
    """
    checks: list[Column] = []
    if RESCUED in df.columns:
        checks.append(F.when(F.col(RESCUED).isNotNull(), F.lit("rescued_data")))
    for c in spec.required:
        if c in df.columns:
            checks.append(F.when(F.col(c).isNull(), F.lit(f"missing_{c}")))
        else:  # the whole column is absent from the file
            checks.append(F.lit(f"missing_{c}"))
    for c in spec.timestamps:
        bad = F.col(c).isNotNull() & F.try_to_timestamp(F.col(c)).isNull()
        checks.append(F.when(bad, F.lit(f"bad_{c}")))
    for c, values in spec.allowed.items():
        bad = F.col(c).isNotNull() & ~F.col(c).isin(*values)
        checks.append(F.when(bad, F.lit(f"bad_{c}")))
    reason = F.concat_ws(",", *checks)  # concat_ws skips nulls
    return F.when(reason != "", reason)


def with_quarantine_reason(df: DataFrame, spec: SourceSpec) -> DataFrame:
    return df.withColumn(REASON, quarantine_reason(df, spec))


def bronze_stream(spark: SparkSession, cfg: dict, spec: SourceSpec, run_id: str) -> DataFrame:
    df = read_landing(
        spark,
        landing_path(cfg, spec.name),
        spec.file_format,
        checkpoint_path(cfg, f"bronze_{spec.name}/schema"),
        spec.schema_hints,
        spec.reader_options,
    )
    return with_quarantine_reason(add_ingest_metadata(df, run_id), spec)


def run_source(spark: SparkSession, cfg: dict, spec: SourceSpec, run_id: str) -> dict:
    """Load every new file for one source and return counts for the run log.

    Idempotent through the checkpoint: a rerun with no new files writes nothing.
    """
    target = table_name(cfg, "bronze", spec.table)
    query = write_available_now(
        bronze_stream(spark, cfg, spec, run_id),
        target,
        checkpoint_path(cfg, f"bronze_{spec.name}/stream"),
        merge_schema=True,
    )
    rows_in = sum(_input_rows(p) for p in query.recentProgress)
    if not spark.catalog.tableExists(target):  # first run and no files yet
        return {"rows_in": rows_in, "rows_out": 0, "rows_quarantined": 0}
    spark.sql(f"COMMENT ON TABLE {target} IS 'Grain: {spec.grain}'")
    # rows from this job run, including an earlier attempt if the task was retried
    written = spark.table(target).filter(F.col("_run_id") == run_id)
    return {
        "rows_in": rows_in,
        "rows_out": written.count(),
        "rows_quarantined": written.filter(F.col(REASON).isNotNull()).count(),
    }


def _input_rows(progress) -> int:
    """Rows read in one micro-batch. Progress is a dict or an object depending on
    the PySpark version, and on serverless numInputRows can be present but null."""
    value = progress.get("numInputRows") if isinstance(progress, dict) else None
    if value is None and not isinstance(progress, dict):
        value = getattr(progress, "numInputRows", None)
    return int(value or 0)


def quarantine_view_sql(cfg: dict, sources: list[str]) -> str:
    """One view over every bronze table's bad rows. A view, not a copy: it can
    never disagree with bronze, and there's nothing extra to keep idempotent."""
    parts = [
        f"SELECT '{name}' AS source, {REASON} AS reason, _source_file, _ingested_at, _run_id, "
        f"to_json(struct(*)) AS record FROM {table_name(cfg, 'bronze', SOURCES[name].table)} "
        f"WHERE {REASON} IS NOT NULL"
        for name in sources
    ]
    view = table_name(cfg, "bronze", "quarantine")
    comment = "Grain: one row per bronze row that failed a check, from any source"
    return f"CREATE OR REPLACE VIEW {view} COMMENT '{comment}' AS\n" + "\nUNION ALL\n".join(parts)
