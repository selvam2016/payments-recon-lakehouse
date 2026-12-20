"""DQ task: run conf/dq.yml for one as-of date, after gold_recon.

Every result goes to ops.dq_result first; then the task fails if a critical
check failed, so the failure email goes out and the run log says
DataQualityError. After a backfill it checks the last as-of date only: the
uniqueness checks cover every run in the table anyway. It also (re)creates the
views the dashboard reads (recon/quality/serving.py).
"""

import argparse
from datetime import date
from pathlib import Path

from pyspark.sql import SparkSession

from recon.quality.checks import load_checks
from recon.quality.runner import raise_on_critical, run_checks, write_results
from recon.quality.serving import serving_views_sql
from recon.utils.config import load_config
from recon.utils.run_log import track_run


def _date_or_none(value: str) -> date | None:
    return date.fromisoformat(value) if value.strip() else None


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--env", required=True, choices=["dev", "prod"])
    parser.add_argument("--conf-dir", required=True)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--run-date", required=True, type=date.fromisoformat)
    parser.add_argument("--as-of", default="", type=_date_or_none)
    args = parser.parse_args()

    cfg = load_config(args.env, Path(args.conf_dir))
    checks = load_checks(Path(args.conf_dir) / "dq.yml")
    spark = SparkSession.builder.getOrCreate()
    as_of = args.as_of or args.run_date
    with track_run(spark, cfg, "gold", "dq_check", args.run_id, as_of) as counts:
        results = run_checks(spark, cfg, checks, as_of, args.run_date, args.run_id)
        write_results(spark, cfg, results)
        # created here, not in gold: they read ops.dq_result, which exists from now on
        for statement in serving_views_sql(cfg):
            spark.sql(statement)
        for r in results:
            print(f"{r['severity']:8} {r['status']:6} {r['check_name']}: {r['failing_rows']}")
        counts.update(rows_in=len(checks), rows_out=len(results))
        raise_on_critical(results)


if __name__ == "__main__":
    main()
