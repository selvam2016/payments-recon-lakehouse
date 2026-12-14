# 2026-12-15: dq_check ran twice in a job with no retries

## Symptom

While testing the data quality task, I copied one row in `gold.fact_recon_result` on purpose so the uniqueness check would fail. It did: `payflow-gold-dev` went red, the failure email arrived, and `ops.dq_result` named the duplicated key (`2026-12-12|TXN-20261208-000013`).

But `ops.job_run` had two `dq_check` FAILED rows for that one job run, and the CLI printed two tracebacks from two different Python processes. The task had no retry setting at all.

## Cause

On serverless compute, Lakeflow Jobs retries a failed task by itself ("auto-optimized retries") unless it's told not to. Leaving `max_retries` out doesn't mean zero retries there.

My first fix was `max_retries: 0`. On the next red run there were still two attempts. What stopped it was the task setting `disable_auto_optimization: true`.

## Fix

`dq_check` in `resources/gold_job.yml` has both settings, and `tests/unit/test_bundle.py` checks them. Two red runs after the change each made one attempt; rerunning the broken date (gold_job with as_of 2026-12-12) replaced the copied row and every check passed.

The other tasks keep their explicit `max_retries: 1`. A retry helps them (a schema change in bronze stops the stream once, the retry carries on) and they're idempotent, so a second attempt can't duplicate anything.

## What the retry did and didn't do

Nothing was counted twice. `ops.dq_result` kept one row per check for the run, because a retry with the same run id replaces its own rows. `ops.job_run` logs one row per attempt by design, which is how I noticed. The cost was a second minute of compute and a second error, and on a check that will fail the same way every time, that's pure waste.

## Lessons

- Defaults differ between compute types. On serverless, "no retry setting" isn't "no retries".
- I checked the fix on dev before believing it. The first fix came from a forum answer, and it didn't hold.
- Idempotent writes made this a nuisance instead of a data problem.
