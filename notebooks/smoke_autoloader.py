"""Smoke job: proves the whole path works on Free Edition before anything is
built on it. Reads the files in landing/files/_smoke with Auto Loader and appends
them to ops.smoke_autoloader. Rerunning it adds no rows, because the checkpoint
already lists those files.

Table grain: one row per JSON record in a _smoke file.
"""

import argparse
from pathlib import Path

from pyspark.sql import SparkSession

from recon.ingestion.autoloader import (
    add_ingest_metadata,
    read_landing,
    write_available_now,
)
from recon.utils.config import checkpoint_path, landing_path, load_config, table_name


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--env", required=True, choices=["dev", "prod"])
    # The wheel doesn't carry conf/, so the job passes the deployed copy's path
    parser.add_argument("--conf-dir", required=True)
    args = parser.parse_args()

    cfg = load_config(args.env, Path(args.conf_dir))
    spark = SparkSession.builder.getOrCreate()
    target = table_name(cfg, "ops", "smoke_autoloader")

    df = read_landing(
        spark,
        landing_path(cfg, "_smoke"),
        "json",
        checkpoint_path(cfg, "smoke_autoloader/schema"),
    )
    write_available_now(
        add_ingest_metadata(df), target, checkpoint_path(cfg, "smoke_autoloader/stream")
    )

    rows = spark.table(target).count()
    print(f"{target}: {rows} rows")


if __name__ == "__main__":
    main()
