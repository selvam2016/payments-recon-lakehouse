"""Gold task: silver -> star schema facts and this run's recon results.

--as-of is the day the run is for (default: the job's start date). With
--backfill-from it replays one run per day from that date, oldest first, which
is how I load history after a bulk upload.
"""

import argparse
from datetime import date
from pathlib import Path

from pyspark.sql import SparkSession

from recon.reconcile.gold import as_of_dates, run_recon
from recon.utils.config import load_config
from recon.utils.run_log import track_run


def _date_or_none(value: str) -> date | None:
    # job parameters can't be left out, only left empty
    return date.fromisoformat(value) if value.strip() else None


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--env", required=True, choices=["dev", "prod"])
    parser.add_argument("--conf-dir", required=True)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--run-date", required=True, type=date.fromisoformat)
    parser.add_argument("--as-of", default="", type=_date_or_none)
    parser.add_argument("--backfill-from", default="", type=_date_or_none)
    args = parser.parse_args()

    cfg = load_config(args.env, Path(args.conf_dir))
    spark = SparkSession.builder.getOrCreate()
    for as_of in as_of_dates(args.as_of or args.run_date, args.backfill_from):
        # one run log row per as-of date, so a failed day in a backfill is visible
        with track_run(spark, cfg, "gold", "gold_recon", args.run_id, as_of) as counts:
            counts.update(run_recon(spark, cfg, as_of, args.run_id))
        print(f"gold_recon {as_of}: {counts}")


if __name__ == "__main__":
    main()
