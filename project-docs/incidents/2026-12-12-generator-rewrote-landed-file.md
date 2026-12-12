# 2026-12-12: bronze ledger one row off after a bigger upload

## Symptom

I had loaded 3 days of generated data into bronze. Then I generated 16 days, uploaded them with `--overwrite` and ran the bronze job again. Every count matched the generator manifest except the ledger: 29,280 rows in `bronze.ledger_raw`, 29,279 expected.

## Cause

The generator wrote a different file for 3 Dec depending on how many days I asked for. Double bookings are deleted in the next day's change file, but on the last generated day there was no next day, so the generator deleted them the same evening instead. In the 3-day run, 3 Dec was the last day. In the 16-day run it wasn't. The extra random draws for those same-day deletes also shifted the rest of that day's changes.

| 3 Dec change file | rows | U | D |
| --- | --- | --- | --- |
| from `--days 3` | 1,969 | 20 | 8 |
| from `--days 16` | 1,968 | 21 | 6 |

`--overwrite` replaced the file under the same path. Auto Loader tracks files by path, so it treated it as already loaded and skipped it. Bronze kept the 3-day version, which accounts for the extra row exactly.

Bronze did what it should. The bug was in the generator: a landed file changed after the fact, which a real source never does.

## Fix

- Double bookings are always deleted in the next day's file. On the last generated day the extra entry stays in the ledger when the run ends; that is the true state at that point.
- New test: a 3-day run and a 5-day run must write byte-identical landing files for the shared days. It fails on the old code with exactly `ledger/changes/2026-12-03/20261204-020000000.parquet`.
- On the 30-day run only the last day's change file and the ground truth change: deletes 146 → 142, final ledger 53,520 → 53,524. Gateway, settlement, merchant files and the full load are byte-identical.
- Dev bronze still holds the old 3 Dec file, so it gets reset (bronze tables and their checkpoints dropped, files loaded again) before I build silver on it.

## Lessons

- "Same seed, same output" isn't enough. A generated day also has to be stable when the range around it changes. Now there's a test for that.
- Auto Loader's path tracking is a contract: a file name means fixed content. Anything that rewrites a landed file goes around it silently. `cloudFiles.allowOverwrites` would reload it, but then bronze holds both versions.
- When a count is off by one, work out what the number should be before touching code. Predicting 29,280 from the two file versions proved bronze right and the generator wrong.
