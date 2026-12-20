# Incidents

Things that broke while I built this. None of them is invented; the ones I caused on purpose to test something say so.

| Date | What I saw | Cause | What changed |
| --- | --- | --- | --- |
| 8 Dec | [Local PySpark tests crash with no traceback](2026-12-08-pyspark-worker-crash-windows.md) | Worker bug in PySpark 3.5.2 to 3.5.5 on Windows | Newer version, found by testing versions one by one |
| 10 Dec | [First deploy can't create the catalog](2026-12-10-catalog-create-default-storage.md) | Free Edition only creates catalogs through the UI | Catalog taken out of the bundle |
| 12 Dec | [Bronze job fails after loading the data](2026-12-12-bronze-null-row-count.md) | Serverless reports the streamed row count as null | Rows counted from the table |
| 12 Dec | [Bronze ledger one row off](2026-12-12-generator-rewrote-landed-file.md) | My generator rewrote a file that had already landed | Generated days never change, and a test checks it |
| 15 Dec | [A task ran twice with no retries set](2026-12-15-dq-task-retried-without-retries.md) | Serverless retries failed tasks by default | Retries switched off for the checks |
