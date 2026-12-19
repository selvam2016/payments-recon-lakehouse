"""Governance task: masks, PII tags and analyst grants for one environment.

Run it after the tables exist, and again after a table has been recreated.
"""

import argparse
from datetime import date
from pathlib import Path

from pyspark.sql import SparkSession

from recon.governance.access import apply_governance
from recon.utils.config import load_config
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
    with track_run(
        spark, cfg, "governance", "apply_governance", args.run_id, args.run_date
    ) as counts:
        counts.update(apply_governance(spark, cfg))


if __name__ == "__main__":
    main()
