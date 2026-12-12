"""Last bronze task: rebuild the bronze.quarantine view over every bronze table
and log how many rows this run quarantined."""

import argparse
from datetime import date
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from recon.ingestion.bronze import quarantine_view_sql
from recon.ingestion.sources import SOURCES
from recon.utils.config import load_config, table_name
from recon.utils.run_log import track_run


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--env", required=True, choices=["dev", "prod"])
    parser.add_argument("--conf-dir", required=True)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--run-date", required=True, type=date.fromisoformat)
    args = parser.parse_args()

    cfg = load_config(args.env, Path(args.conf_dir))
    spark = SparkSession.builder.getOrCreate()
    with track_run(spark, cfg, "bronze", "bronze_quarantine", args.run_id, args.run_date) as counts:
        present = [
            name
            for name, spec in SOURCES.items()
            if spark.catalog.tableExists(table_name(cfg, "bronze", spec.table))
        ]
        if present:
            spark.sql(quarantine_view_sql(cfg, present))
            view = spark.table(table_name(cfg, "bronze", "quarantine"))
            counts["rows_quarantined"] = view.filter(F.col("_run_id") == args.run_id).count()
            print(f"quarantine view over {present}; this run: {counts['rows_quarantined']} rows")


if __name__ == "__main__":
    main()
