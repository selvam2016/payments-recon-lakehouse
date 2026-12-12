"""Bronze task for one source: Auto Loader from landing/files/<source> into
bronze.<source>_raw. The job runs one task per source, in parallel.

Rerunning adds nothing: the checkpoint already lists every file it has loaded.
"""

import argparse
from datetime import date
from pathlib import Path

from pyspark.sql import SparkSession

from recon.ingestion.bronze import run_source
from recon.ingestion.sources import SOURCES
from recon.utils.config import load_config
from recon.utils.run_log import track_run


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--env", required=True, choices=["dev", "prod"])
    parser.add_argument("--conf-dir", required=True)  # the wheel doesn't carry conf/
    parser.add_argument("--source", required=True, choices=sorted(SOURCES))
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--run-date", required=True, type=date.fromisoformat)
    args = parser.parse_args()

    cfg = load_config(args.env, Path(args.conf_dir))
    spark = SparkSession.builder.getOrCreate()
    with track_run(
        spark, cfg, "bronze", f"bronze_{args.source}", args.run_id, args.run_date
    ) as counts:
        counts.update(run_source(spark, cfg, SOURCES[args.source], args.run_id))
    print(f"bronze_{args.source}: {counts}")


if __name__ == "__main__":
    main()
