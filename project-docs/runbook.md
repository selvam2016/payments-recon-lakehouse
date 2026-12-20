# Runbook

What I do when something needs doing in dev or prod. Commands assume the CLI profile `payflow` and that I've run `databricks auth login --profile payflow`.

## Release to prod

Only from `main`, after the PR is merged and CI is green on main.

```
git checkout main
git pull
git status                                   # must be clean
uv run pytest
databricks bundle validate -t prod -p payflow
databricks bundle deploy -t prod -p payflow
```

If deploy says the branch doesn't match, I'm not on `main`. Don't use `--force`; switch branch.

After a deploy, run one day and check it:

```
databricks bundle run daily_job -t prod -p payflow --params as_of=<YYYY-MM-DD>
```

```sql
SELECT published_through, break_type, count(*) FROM payflow_prod.gold.recon_published GROUP BY ALL ORDER BY 2;
SELECT job, task, run_date, status, rows_in, rows_out, error_class FROM payflow_prod.ops.job_run ORDER BY started_at DESC LIMIT 10;
```

Rolling back: check out the last good commit on a branch, revert the bad commit through a PR, merge, deploy again. Data needs no rollback step for a code-only change: every write replaces its own date window, so rerunning the affected as-of dates with the fixed code overwrites the bad results.

## Daily run failed

1. Read the failure emails. There are two: the layer job's names the failed task, the daily job's only says which layer. Open the layer job's run.
2. `ops.job_run` has the error class per task. For gold, `ops.dq_result` shows which check failed and up to 5 sample keys:

   ```sql
   SELECT severity, status, check_name, failing_rows, sample FROM payflow_prod.ops.dq_result
   WHERE run_id = '<run id>' ORDER BY severity, check_name;
   ```

3. Finance is safe in the meantime: `gold.recon_published` stays on the last day that passed.
4. Fix the cause (data or code). If code, it goes through a PR and a prod deploy first.
5. Repair the run in the UI (Jobs & Pipelines → payflow-daily-prod → the failed run → Repair run). Only the failed task and what it skipped run again. If the repair happens on a later day and the run had no `as_of`, set `as_of` to the original day in the repair dialog.

## Dashboard

- **It stopped moving:** look at "Last run: data checks". Failed means a critical check stopped publishing on purpose; follow "Daily run failed". Passed but old means nobody ran the daily job.
- **Bank file not arrived:** expect a day of "Missing in settlement". No action until the file is more than 3 days late; after that the breaks are final and someone has to ask the bank. When the file lands, the next daily run clears them.
- **Changing a chart:** edit it in the dev workspace, pull it back into the repo and open a PR. An edit made only in the workspace is refused or lost at the next deploy.

  ```
  databricks bundle generate dashboard --resource payflow_recon -t dev -p payflow --force
  ```

- **An analyst can't see data:** they need to be in the analysts group, and the group needs "Can use" on the SQL warehouse (SQL Warehouses → Permissions). The bundle doesn't manage the warehouse, so that one is set by hand.

## Backfill a date range

After a bulk upload or a fix to the recon logic:

```
databricks bundle run backfill_job -t prod -p payflow --params from_date=<YYYY-MM-DD>,to_date=<YYYY-MM-DD>
```

One iteration per date, oldest first, then DQ for `to_date`. A failed date shows up as its own iteration; repair reruns only that one.

## Access and masks

The groups (`payflow_engineers`, and the analysts group in `conf/<env>.yml`) are created in the workspace settings, and my user must be in `payflow_engineers`. Then:

```
databricks bundle run governance_job -t prod -p payflow
```

Run it again after a silver table has been dropped and recreated: a new table starts without masks. If the job says analysts can do more than read gold, revoke what it lists and rerun it.

## Turning the schedule on

Every schedule is deployed paused. To run daily at 07:00 IST, set `pause_status: UNPAUSED` in `resources/daily_job.yml`, merge, deploy. Pause it again (same way) before a break so the Free Edition quota isn't spent on runs nobody reads.
