"""Helpers for the Delta tests: a throwaway catalog layout and bronze loaded the
way the bronze job loads it, so silver and gold tests start from the same place."""

from recon.ingestion.autoloader import add_ingest_metadata
from recon.ingestion.bronze import with_quarantine_reason
from recon.ingestion.sources import SOURCES
from recon.utils.config import table_name


def make_cfg(tmp, prefix):
    schemas = {layer: f"{prefix}_{layer}" for layer in ("bronze", "silver", "gold", "ops")}
    return {
        "catalog": "spark_catalog",
        "schemas": schemas,
        "storage": {"checkpoint_volume": str(tmp / "checkpoints")},
        "recon": {"settlement_grace_days": 3, "business_timezone": "Asia/Kolkata"},
    }


def create_schemas(spark, cfg):
    for schema in cfg["schemas"].values():
        spark.sql(f"CREATE DATABASE IF NOT EXISTS {schema}")


def load_bronze(spark, cfg, landing):
    """Bronze as the bronze job builds it, but with a batch read: the same columns,
    ingest metadata and quarantine reasons, without Auto Loader."""
    for spec in SOURCES.values():
        files = sorted(str(p) for p in (landing / spec.name).rglob("*") if p.is_file())
        reader = spark.read.format(spec.file_format).options(**spec.reader_options)
        if spec.schema_hints:
            reader = reader.schema(spec.schema_hints)
        df = with_quarantine_reason(add_ingest_metadata(reader.load(files), "bronze-run"), spec)
        df.write.format("delta").mode("append").saveAsTable(table_name(cfg, "bronze", spec.table))
