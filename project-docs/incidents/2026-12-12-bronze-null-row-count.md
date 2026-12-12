# 2026-12-12: bronze job failed after loading the data

## Symptom

The first run of `payflow-bronze-dev` failed on all four source tasks, each one twice (first attempt and the retry), after about 6 minutes. The failure email said `bronze_gateway` failed and the quarantine task was skipped. Every task had the same error:

```
TypeError: int() argument must be a string, a bytes-like object or a real number, not 'NoneType'
  in _input_rows(progress): return int(progress.get("numInputRows", 0))
```

## Cause

The Auto Loader streams themselves worked. The error came afterwards, in my code that sums `numInputRows` across the stream's progress reports for the run log. On serverless the progress came back as a dict where `numInputRows` was present but null. `dict.get(key, 0)` only falls back to 0 when the key is missing, so I passed `None` to `int()`.

The retry made no difference. The first attempt had already loaded the files and committed the checkpoint, so the retry found no new files and crashed on the same line.

## Fix

`_input_rows` now treats a missing or null count as 0, and a unit test covers a dict count, a null count, a missing key and an object. After redeploying, the next run loads nothing new (the checkpoint already lists the files) and finishes the parts that never ran: the table comments, the quarantine view and SUCCESS rows in `ops.job_run`.

## Follow-up

The third run (16 days uploaded, so new files to load) showed `rows_in` 0 even though it loaded 23,284 gateway rows: serverless reports `numInputRows` as null every time, not only once. Progress was the wrong source for this number. Bronze drops no rows, so `rows_in` is now the number of rows the run wrote, counted from the table by `_run_id`, and the progress parsing is gone.

## Lessons

- A task can fail after its data is committed. The FAILED status alone didn't tell me whether bronze had the rows; the table counts and the checkpoint did. With checkpointed streams, rerunning after a fix is safe.
- Bookkeeping code (counts, logging) can fail a job that did its real work. It needs the same defensive handling as the load itself.
- Some code only meets real Databricks responses when it runs there. My local tests used progress objects I made up. In the end I stopped depending on that response at all and counted from the table, which I can test locally.
