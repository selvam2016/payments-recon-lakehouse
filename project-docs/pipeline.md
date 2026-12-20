# How the pipeline works

The detail behind the [README](../README.md): what each layer does, the rules it follows and why. File paths are from the repo root.

- [Design decisions](#design-decisions)
- [Generating data](#generating-data)
- [Bronze](#bronze)
- [Silver](#silver)
- [Gold and reconciliation](#gold-and-reconciliation)
- [Data quality](#data-quality)
- [Orchestration](#orchestration)
- [Dashboard and alerts](#dashboard-and-alerts)
- [Governance](#governance)
- [Running the jobs by hand](#running-the-jobs-by-hand)
- [How a change reaches prod](#how-a-change-reaches-prod)

## Design decisions

**A late bank file must not create false breaks or count twice.** The file for day D is due on D+1 but can come 3 days later. Each run re-checks the last 4 payment dates, and only counts bank lines that had arrived by the run's date. After that the outcome is final. I rejected checking each day once (every late file would stay a break) and re-checking everything daily (cost grows forever).

**A resolved break gets a new row, the old one stays.** If a payment was missing on the 12th and settled on the 13th, finance can see both. A rerun replaces only its own date with `replaceWhere`. Updating in place would be a smaller table with no history.

**Match on payment id, then on rupees within 0.01.** The comparison is bank INR against ledger INR, so a dollar payment needs no rate from me. Anything above one paisa is a real difference, including a wrong FX rate.

**Ledger changes are applied by commit time, not by arrival.** One file can insert, correct and post the same entry. I keep the last change per entry, and MERGE only applies it if it's newer than what's stored. Deletes stay as tombstones; a hard delete would let an older change bring the row back.

**Only broken numbers stop the report.** Wrong keys, or a payment lost in a join, fail the job. A late bank file or a double booking only warns. The check I trust most is the balance: every payment in the window has exactly one result. A join that drops rows passes every column check and fails this one.

**Finance reads published results, never the latest run.** The recon writes before the checks run, so a bad day would be visible for a while. The dashboard views stop at the last date that passed.

**The ledger feed is simulated.** The generator writes change files in the shape AWS DMS produces. That's enough to test ordering, updates and deletes. Real log-based CDC would add a live database, log retention and slot handling, and a delay to monitor.

**Plain PySpark on Lakeflow Jobs.** Declarative pipelines would hide the MERGE logic I wanted to write and test. Airflow makes sense when several systems have to be coordinated; everything here is in one workspace.

## Generating data

The three sources are synthetic. `generator/` writes them on my laptop with known problems mixed in, plus a ground-truth file that says what the recon should conclude for every transaction. That file is how I measure the recon later: without it I could only say the pipeline ran, not that it got the answers right.

```
uv run python -m generator.run --days 1                       # one business day into data/
uv run python -m generator.run --days 30                      # the full month
uv run python -m generator.run --days 30 --as-of 2026-12-10   # only files that have arrived by 10 Dec
```

Settings and rates live in `generator/config.yml`. Same seed and settings give byte-identical files, so a bug found on one run can be reproduced on the next.

What lands in `data/landing/` (same layout as the landing volume):

| Source | File | Notes |
| --- | --- | --- |
| Gateway | `gateway/<date>/gateway_<date>_<HH>.json` | JSON lines, one file per hour. Amounts in minor units (`amount_minor`, paise or cents) like most payment APIs. A `channel` field appears from day 15 |
| Bank settlement | `settlement/received=<arrival date>/settlement_<date>.csv` | One file per business date, normally lands the next day; about 1 in 10 lands 1 to 3 days late. The folder is the day the bank delivered it (`settlement_date` inside is always the next day, so the folder is the only record of a late file). Amounts in INR |
| Merchants | `merchants/merchants_<date>.csv` | Full merchant list each day. A few merchants change name, MCC or bank account each week |
| Ledger | `ledger/full_load/LOAD00000001.parquet` | First day's bookings in DMS full-load shape (`Op` = I, `commit_ts`) |
| Ledger changes | `ledger/changes/<date>/<yyyymmdd-hhmmssfff>.parquet` | One file per day from day 2, written at 02:00 the next morning. Same columns as the full load |

Problems injected (a transaction gets at most one, so it has exactly one expected outcome):

| Problem | Rate | Expected outcome |
| --- | --- | --- |
| Gateway sends the same event twice | 1.5% | duplicate |
| Bank settles a different amount (rounding, short settlement, wrong FX rate) | 0.5% | amount_mismatch |
| Never appears in the bank file | 0.3% | missing_in_settlement |
| Never booked in the ledger | 0.3% | missing_in_ledger |
| Bank file arrives late, nothing else wrong | 1 file in 10 | late_settled |
| Broken gateway record (bad amount, no txn_id, bad timestamp) | 0.1% | quarantined |

`data/ground_truth/` has `transactions.csv` (one row per transaction), `merchant_changes.csv`, `ledger_changes.csv` and `ledger_final.parquet`. `data/manifest.csv` lists every file with the date it arrives, and `data/summary.json` has the counts. Card numbers are never generated, only the last 4 digits.

### Ledger change files

There's no live ledger database here. The generator writes the ledger in DMS output format instead: a full load, then one change file per day. Every row has `Op` (I insert, U update, D delete) and `commit_ts`. An update carries the full row after the change; a delete carries the row as it was.

Each day's file holds that day's new bookings plus three kinds of change, a few per day:

| Change | What happens | Why it's there |
| --- | --- | --- |
| Status update | An earlier booking moves from BOOKED to POSTED | Updates to rows from older files |
| Amount correction | Booked with a wrong amount, corrected later that evening, sometimes posted after that | Several changes to one row in one file; only commit order gives the right amount |
| Double booking | The same transaction booked twice under two entry ids; the extra one is deleted the next day | Hard deletes, which a query on `updated_at` would never see |

A day's files never depend on how many days I generate: a 3-day run and a 30-day run write byte-identical files for the first 3 days, and a test checks it. Real sources never rewrite a file that has landed, and Auto Loader wouldn't reload one anyway. So an extra entry booked on the last generated day is still in the ledger when the run ends; its delete belongs to the next day's file.

Example from the month run, one entry in the 2 Dec file:

```
Op  commit_ts (UTC)       entry_id             amount_inr  status
I   2026-12-02 02:34:58   LE-20261202-000124   546.05      BOOKED
U   2026-12-02 03:43:58   LE-20261202-000124   983.52      BOOKED
U   2026-12-02 04:32:58   LE-20261202-000124   983.52      POSTED
```

After every change is applied in commit order, the ledger matches `ground_truth/ledger_final.parquet`, so the transaction ground truth above still holds. `generator/replay.py` does that in plain Python, which is the logic silver has to reproduce:

```
uv run python -m generator.replay --out data                    # matches
uv run python -m generator.replay --out data --order reverse    # deleted rows come back, old amounts win
```

The feed is simulated. Silver only depends on the file shape, so it would work the same on change files from a real CDC tool.

Upload a run to dev (the volume path is in `conf/dev.yml`):

```
databricks fs cp -r data/landing dbfs:/Volumes/payflow_dev/landing/files -p payflow
databricks fs ls dbfs:/Volumes/payflow_dev/landing/files -p payflow
```

## Bronze

Bronze is the record of what arrived. One Auto Loader stream per source reads new files from the landing volume with `availableNow` (process what's waiting, then stop) and appends them to a Delta table. The checkpoint in `ops.checkpoints` remembers which files were loaded, so rerunning the job loads nothing twice.

| Table | Grain |
| --- | --- |
| `bronze.gateway_raw` | one row per gateway record as received (duplicates and broken records included) |
| `bronze.settlement_raw` | one row per line of a bank settlement file |
| `bronze.merchants_raw` | one row per merchant per daily snapshot file |
| `bronze.ledger_raw` | one row per ledger change (full load and daily change files, Op I/U/D) |
| `bronze.quarantine` (view) | one row per bronze row that failed a check, from any source |
| `ops.job_run` | one row per job task attempt |

Every row gets `_source_file`, `_ingested_at` and `_run_id` (the job run that loaded it).

Types I don't let Auto Loader guess are pinned with schema hints (`src/recon/ingestion/sources.py`): IDs, card last 4 digits, MCC and bank accounts stay text so leading zeros survive, and money is DECIMAL. A test checks those hints against the columns the generator writes, so the file contract can't drift on one side only.

Bad rows are kept, not dropped. A row gets a `_quarantine_reason` when a value didn't fit its type (Auto Loader puts it in `_rescued_data`), a required column is null, a timestamp doesn't parse, or the ledger `Op` isn't I, U or D. Silver skips those rows; the `bronze.quarantine` view lists them in one place. I chose a view over a second table so it can never disagree with bronze.

When a source adds a column (the gateway's `channel` from day 15), Auto Loader records the new schema and stops the stream on purpose. The task retries once and carries on with the new column; the Delta table takes it through `mergeSchema`.

## Silver

Silver is one clean version of every record. Each table reads its bronze table as a stream with `availableNow`, so a run only sees bronze rows it hasn't processed, and writes each micro-batch with a Delta MERGE.

| Table | Grain |
| --- | --- |
| `silver.transactions` | one row per gateway transaction (`txn_id`), resent copies collapsed |
| `silver.settlement` | one row per bank settlement line (`settlement_id`) |
| `silver.ledger` | one row per ledger entry (`entry_id`), latest state, deletes kept as `is_deleted` |
| `silver.dim_merchant` | one row per merchant per version (SCD2), one `is_current` row per merchant |

Every MERGE has a condition, so running a batch twice changes nothing. That matters because a retry or a lost checkpoint replays bronze rows:

- **transactions**: the gateway resends a payment when it gets no acknowledgement, and the resend can land in a later file. I keep the first copy and store `received_count`. The count is recounted from all of bronze for every transaction in the batch, not added to, so a replay can't inflate it. Gold reads `received_count > 1` as a duplicate.
- **ledger**: a change file can hold an insert, a correction and a posting for one entry. MERGE fails with "multiple source rows matched" if two source rows hit one target row, so I first keep the last change per entry by `commit_ts`. The MERGE only applies it if it's newer than the stored `commit_ts`. Deletes stay as tombstones (`is_deleted = true` with their `commit_ts`), so an older change arriving late can't bring a deleted entry back. A hard delete would forget that the entry ever existed.
- **dim_merchant**: one snapshot date at a time, oldest first, in a single MERGE per date. The source is staged twice: keyed rows close the current version when the hash of the tracked columns differs, and null-keyed rows (which never match) insert the new version. Closing and inserting as two statements could leave a merchant with no current row if the second failed. `valid_to` is exclusive, so a transaction on day D joins the version where `valid_from <= D < valid_to`.
- **settlement**: if the bank resends a file, the line loaded last wins. `received_date` comes from the landing folder (`received=<date>`), because it's the only record of when the bank actually delivered the file. Auto Loader also adds a `received` column to bronze from the folder name (Hive-style partition inference); I don't rely on it, since the path is there either way.

`ops.job_run` gets rows in and out per task from the Delta table history (`numSourceRows`, rows inserted/updated/deleted). The foreachBatch function runs on the cluster, away from the notebook, so counters it updates in Python never come back.

I didn't use Lakeflow Declarative Pipelines (`APPLY CHANGES`) for this. It does the same job, but it hides the merge logic I want to own and test, and Free Edition allows one active pipeline per type.

## Gold and reconciliation

Gold is a small star schema plus the recon results finance reads in the morning.

| Table | Grain |
| --- | --- |
| `gold.dim_date` | one row per calendar day (`date_key` yyyymmdd, Indian fiscal year) |
| `gold.dim_merchant` | view over `silver.dim_merchant`, one row per merchant version, bank account masked |
| `gold.dim_break_type` | one row per recon outcome, with the rule order |
| `gold.fact_transaction` | one row per gateway transaction |
| `gold.fact_settlement` | one row per bank settlement line |
| `gold.fact_recon_result` | one row per transaction per business date per recon run (`as_of_date`) |
| `gold.recon_latest` | view: one row per transaction, outcome from its latest run |

Facts carry `date_key` and the `merchant_sk` that was valid on the transaction date, not the current one, so a payment from before a bank account change still points at the old account.

A recon run is for one as-of date and re-checks business dates `as_of - 4` to `as_of - 1`: the bank file for day D is due on D+1 and may be up to 3 days late (`settlement_grace_days` in conf). Only bank lines received by the as-of date count. The first rule that applies wins:

1. `received_count > 1`: duplicate
2. no live ledger entry: missing in ledger
3. no bank line received yet: missing in settlement (can still clear in a later run)
4. bank amount and ledger INR amount differ by more than 0.01: amount mismatch
5. bank line arrived after D+1: late settled
6. otherwise: matched

The keys come from all three sources, so a bank or ledger line with no gateway payment gets a row too (`missing_in_gateway`) instead of disappearing in an inner join. `ledger_entry_count` is stored on every result: above 1 means a double booking whose delete hasn't arrived yet. The outcome stays on the six rules and the data quality checks flag it.

`fact_recon_result` is append-only history. A late file doesn't edit an old result; the next run writes a new row. If the bank file for 9 Dec lands on 13 Dec, the 12 Dec run says missing in settlement and the 13 Dec run says late settled, and both rows stay. Rerunning an as-of date replaces only that date's rows (`replaceWhere as_of_date = ...`), and the facts are rewritten only for the window, so a rerun leaves every table as it was.

One simplification: the as-of cut applies to bank arrival only. Gateway and ledger are read as silver has them now. For the daily run that's exact; when I replay old dates it's an approximation.

## Data quality

The checks live in `conf/dq.yml`, one entry per check: the table, the type (not null, unique, accepted values, row count change, or a SQL query that returns the failing rows) and a severity. The `dq_check` task runs them after `gold_recon`, in the same job.

- **critical**: the result is logged, then the task fails, so I get the failure email and the run log says `DataQualityError`. Wrong keys or a broken balance mean the morning numbers can't be trusted.
- **warning**: logged only. Worth a look, not worth stopping finance's report for: a double booking whose delete hasn't arrived, yesterday's bank file not here yet, a bank line the gateway never sent, newly quarantined rows, or yesterday's payment count more than 50% off the 7 days before.

| Table | Grain |
| --- | --- |
| `ops.dq_result` | one row per check per job run per as-of date (status, failing rows, up to 5 failing keys) |

Every result is written before the task fails, so even on a red day the table says what broke. A retry of the same run replaces its own rows.

The check I'd point to first is the balance: every gateway payment in the window must be in that run's results, and every result must have a payment (except `missing_in_gateway`). Together with the unique key on `(as_of_date, txn_id)` that means each payment is counted exactly once. A join that drops rows leaves the rest unique, not null and correctly typed, so the column checks all pass; only the balance catches it.

The uniqueness check on `fact_recon_result` is also the rerun proof: if a rerun ever appended instead of replacing, it fails the next morning.

I wrote the checks myself instead of using Great Expectations (a lot of setup for twelve checks) or Lakeflow expectations (only inside declarative pipelines, which this project doesn't use).

## Orchestration

`payflow-daily` runs the whole chain for one as-of date: bronze, then silver, then gold with the DQ checks. Each step is a "run job" task that calls the layer job, so every task is defined once and the layer jobs still run on their own. A repair run reruns a whole layer job rather than one task inside it; that's fine because every write is idempotent. Schedule: 07:00 Asia/Kolkata, so finance has the result in the morning.

The schedule is deployed paused. Dev only holds generated data, and a daily run with nothing new would use the Free Edition quota for nothing. Switching it on is `pause_status: UNPAUSED` in `resources/daily_job.yml` and a deploy.

`payflow-backfill` takes `from_date` and `to_date`. A small notebook turns them into a list of dates, a for-each task runs the gold recon once per date, oldest first, and the DQ checks run once at the end for `to_date`. Each date is its own iteration in the Jobs UI, so a failed date shows up on its own and a repair reruns just that one. Concurrency is 1: every date writes the same Delta tables, so parallel writers would conflict, and Free Edition runs at most 5 tasks at once anyway.

| View | Grain |
| --- | --- |
| `gold.recon_published` | one row per transaction, latest outcome up to `published_through` |

The dashboard is built on this, not on `recon_latest`. The recon writes its results before the checks look at them, so on a red day `recon_latest` already has numbers nobody has vouched for. `recon_published` stops at the latest as-of date whose most recent DQ run passed every critical check. A failed day keeps the dashboard on the last good one until the day is fixed and rerun. The DQ task recreates the view because it reads `ops.dq_result`.

I kept this on Lakeflow Jobs rather than Airflow: everything here runs inside one Databricks workspace, and Jobs already has retries, repair runs, parameters and for-each for free. Airflow earns its keep when one schedule has to coordinate several systems.

## Dashboard and alerts

The dashboard is a file in the repo (`dashboards/payflow_recon.lvdash.json`) and deploys with the bundle, so dev and prod get the same one. It shows how far results are published, whether the last run passed and the bank file came, breaks per day by type, the rupees in question, how old the breaks are, and the merchants with the most. A second page lists every break.

[Screenshot](images/dashboard.png), from dev data.

| View | Grain |
| --- | --- |
| `gold.recon_breaks` | one row per transaction that is a break in `recon_published` |
| `gold.recon_status` | one row per as-of date that was checked, from its most recent DQ run |

The rules live in these views, not in chart queries, so they're tested (`src/recon/quality/serving.py`). Value in question:

- amount mismatch: the difference only, the rest of the payment is fine
- duplicate: one payment amount per extra copy
- missing in the bank file or the ledger: the whole payment, in INR

A foreign payment with no bank or ledger amount has no rupee value. It's counted separately instead of being added up as if dollars were rupees. Late settled isn't counted: the money arrived.

Alerts are job email notifications. Every job mails me when it fails, and a failed critical check fails the job. A late bank file only logs a warning and shows on the dashboard: files are often 1 to 3 days late, so an email each time would teach me to ignore the emails.

A failed daily run sends two emails: one from the gold job, naming the task that failed, and one from the daily job that called it. I kept both. The layer jobs also run on their own, and then theirs is the only email.

I tested a red day on dev by copying one result row. The uniqueness check failed, the dashboard stayed on the day before, and after the rerun it moved forward again. The break totals on the dashboard match a separate calculation from the source files.

Viewers query with their own permissions, so the gold-only grants below still apply. There's no refresh schedule and the warehouse stops after 10 idle minutes, so nobody looking means nothing running.

## Governance

Full card numbers never enter this project; the gateway sends the last 4 digits. The sensitive columns are `bank_account` (merchant payouts) and `card_last4`.

| Who | Can read | `bank_account` | `card_last4` |
| --- | --- | --- | --- |
| Analysts (`payflow_analysts`) | `payflow_prod.gold` only | last 4 digits, through `gold.dim_merchant` | no access |
| Anyone given silver access later | what they're granted | `XXXX` + last 4 digits | `****` |
| Engineers (`payflow_engineers`) | everything | full value | real value |

The masks are Unity Catalog column masks on `silver.dim_merchant` and `silver.transactions`, so they apply to every query on those tables. A masked view alone would only protect people who use the view. Bronze isn't masked: it's the raw copy silver streams from, and nobody outside engineering gets a grant on it. The columns are tagged `pii` in both layers.

It's all applied by one job, `src/recon/governance/access.py`:

```
databricks bundle run governance_job -t dev -p payflow
```

The job first checks that its user is in the engineers group, and stops before changing anything if not: otherwise it would hide real values from the pipeline itself. At the end it fails if analysts hold any catalog or schema privilege outside gold, which catches a grant made by hand in the UI. It doesn't look for grants on single tables. `BROWSE` is allowed: Unity Catalog gives it to all account users on a catalog created in the UI, and it shows table names, comments and tags but no rows.

The masks are plain `CASE` expressions because Delta MERGE doesn't accept a mask with aggregates or nested policies. Masked tables also lose time travel; nothing here depends on it.

On dev I replayed the merchant and transaction merges with the masks on: no rows changed, and the stored bank accounts had the same checksum before and after. Outside the engineers group, even as the table owner, I only got masked values. I haven't tested an analyst being refused silver, because that needs a second user.

Lineage for `fact_recon_result`, from the landing files to the views finance reads:

```mermaid
flowchart LR
  subgraph landing
    f1[settlement files]
    f2[gateway files]
    f3[ledger files]
    f4[merchant files]
  end
  subgraph bronze
    b1[settlement_raw]
    b2[gateway_raw]
    b3[ledger_raw]
    b4[merchants_raw]
  end
  subgraph silver
    s1[settlement]
    s2[transactions]
    s3[ledger]
    s4[dim_merchant]
  end
  subgraph gold
    g1[fact_recon_result]
    g2[recon_published]
    g3[recon_latest]
  end
  f1 --> b1 --> s1 --> g1
  f2 --> b2 --> s2 --> g1
  f3 --> b3 --> s3 --> g1
  f4 --> b4 --> s4 --> g1
  g1 --> g2
  g1 --> g3
```

I redrew it from the graph Unity Catalog records by itself from the queries the jobs run. The [original screenshot](images/lineage.png) also shows the columns (owner names removed; open it at full size).

## Running the jobs by hand

All of these need a deployed bundle (see the README). Values are for dev.

Smoke test (upload a sample file, run the job, run it again and check the row count doesn't change):

```
databricks fs mkdir dbfs:/Volumes/payflow_dev/landing/files/_smoke -p payflow
databricks fs cp tests/fixtures/smoke/gateway_smoke_1.json dbfs:/Volumes/payflow_dev/landing/files/_smoke/gateway_smoke_1.json -p payflow
databricks bundle run smoke_job -t dev -p payflow
```

Bronze, after uploading generator output to the landing volume:

```
databricks bundle run bronze_job -t dev -p payflow
```

Silver, after bronze (one task per silver table, in parallel):

```
databricks bundle run silver_job -t dev -p payflow
```

Gold and the DQ checks, after silver. With no parameters it runs for today; `backfill_from` replays one run per day so the history looks like a daily schedule built it:

```
databricks bundle run gold_job -t dev -p payflow
databricks bundle run gold_job -t dev -p payflow --params as_of=2026-12-20,backfill_from=2026-12-02
```

The whole day in one go, and a backfill as one run per date:

```
databricks bundle run daily_job -t dev -p payflow --params as_of=2026-12-18
databricks bundle run backfill_job -t dev -p payflow --params from_date=2026-12-02,to_date=2026-12-21
```

## How a change reaches prod

```
feature branch ──PR──► CI (lint + tests) ──merge──► main ──laptop──► bundle deploy -t dev ──► run, check
                                                                └──► bundle deploy -t prod ──► run, check
```

1. Every change goes on a branch and through a PR. CI (`.github/workflows/ci.yml`) runs `uv sync --locked`, ruff and pytest on the PR and again on main after the merge. It has no Databricks credentials: it can't deploy, and nothing that could leak sits in GitHub secrets. `main` only accepts a merge once CI is green.
2. I deploy dev from my laptop with my own OAuth login, run the jobs there and check the numbers.
3. Prod is deployed from the same laptop, from `main` only. The prod target is in production mode with `git.branch: main`, so `bundle deploy -t prod` on any other branch fails before it touches the workspace. That keeps "what's in prod" equal to "what's merged and tested".

Dev and prod are separate catalogs (`payflow_dev`, `payflow_prod`) in the same workspace. Code is the same, `conf/<env>.yml` picks the catalog and volumes, and a test checks that the bundle and the conf files name the same schemas and volumes. A dev run can't write a prod table because it never gets the prod catalog name.

Why not deploy from CI: that needs a Databricks identity in GitHub. A personal access token in secrets is a long-lived credential that can leak. The better way is a service principal with GitHub OIDC federation (short-lived tokens, nothing stored), but that's set up at the account level, which Free Edition doesn't give me. On a paid workspace that's what I'd use, with the same bundle.

Releasing to prod:

```
git checkout main
git pull
databricks bundle validate -t prod -p payflow
databricks bundle deploy -t prod -p payflow
databricks bundle run daily_job -t prod -p payflow --params as_of=<YYYY-MM-DD>
```

Every schedule is deployed paused (a test checks it). Only `payflow-daily` has one; the layer jobs are run by it.
