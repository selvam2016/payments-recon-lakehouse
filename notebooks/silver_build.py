"""Silver task for one table: bronze.<source>_raw -> silver.<table>, by MERGE.

The job runs one task per silver table, in parallel; they read different bronze
tables and write different silver tables, so they never wait on each other.
Rerunning merges nothing new: the checkpoint already lists every bronze row done,
and replayed rows fail the MERGE conditions anyway.
"""

import argparse
from datetime import date
from pathlib import Path

from pyspark.sql import SparkSession

from recon.transforms.silver import SILVER, run_table
from recon.utils.config import load_config
from recon.utils.run_log import track_run


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--env", required=True, choices=["dev", "prod"])
    parser.add_argument("--conf-dir", required=True)  # the wheel doesn't carry conf/
    parser.add_argument("--table", required=True, choices=sorted(SILVER))
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--run-date", required=True, type=date.fromisoformat)
    args = parser.parse_args()

    cfg = load_config(args.env, Path(args.conf_dir))
    spark = SparkSession.builder.getOrCreate()
    with track_run(
        spark, cfg, "silver", f"silver_{args.table}", args.run_id, args.run_date
    ) as counts:
        counts.update(run_table(spark, cfg, args.table, args.run_id))
    print(f"silver_{args.table}: {counts}")


if __name__ == "__main__":
    main()
