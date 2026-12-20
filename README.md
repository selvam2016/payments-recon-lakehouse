# PayFlow Payments Reconciliation Lakehouse

A payments company has three records of the same money: what the gateway authorized, what the bank settled and what the ledger booked. They never fully agree. This pipeline compares them every day, payment by payment, and tells finance which ones don't match, why, and how many rupees are in question.

PayFlow is fictional and the data is synthetic. The pipeline is real: it runs on Databricks Free Edition and costs nothing.

![Finance dashboard, dev data](project-docs/images/dashboard.png)

Result for 1 to 17 December 2026 (30,761 payments):

| Outcome | Payments | Value in question (₹) |
| --- | ---: | ---: |
| Matched | 26,087 | |
| Late settled (bank file late, amounts agree) | 3,903 | |
| Duplicate | 424 | 621,758.58 |
| Amount mismatch | 165 | 6,038.46 |
| Missing in bank settlement | 91 | 123,694.79 |
| Missing in ledger | 91 | 114,507.41 |

The generator that writes the data also writes the right answer for every payment, so I can check the result and not just that the job went green. The counts above equal that ground truth in dev and prod, and a CI test compares it payment by payment on a smaller run.

## Architecture

```mermaid
flowchart TB
  gen["Generator on my laptop<br/>gateway, bank, ledger, merchant files"]
  subgraph databricks["Databricks Free Edition"]
    land[("Landing volume")]
    bronze[("Bronze<br/>raw rows, bad ones flagged")]
    silver[("Silver<br/>typed, deduped, SCD2")]
    gold[("Gold<br/>star schema, recon results")]
    dq{"Data quality<br/>checks"}
    ops[("Ops<br/>run log, check results")]
    pub[("Published views<br/>only dates that passed")]
  end
  dash["Finance dashboard"]
  mail["Failure email"]

  gen -->|"upload"| land
  land -->|"Auto Loader"| bronze
  bronze -->|"stream + MERGE"| silver
  silver -->|"one run per as-of date"| gold
  gold --> dq
  dq -->|"every result"| ops
  dq -->|"passed"| pub
  dq -->|"critical failure"| mail
  pub --> dash
```

| Source | Format | Arrives |
| --- | --- | --- |
| Payment gateway | JSON lines | hourly |
| Bank settlement | CSV, one file per day | next day, about 1 in 10 comes 1 to 3 days later |
| Ledger | change files (insert, update, delete) in DMS output format | daily |
| Merchants | CSV, full list | daily |

One job runs bronze, silver, gold and the checks for a given date. Code reaches it through a PR: GitHub Actions has to pass before a merge, and I deploy prod from `main` on my laptop, so no credentials sit in GitHub. What each layer does in detail is in [project-docs/pipeline.md](project-docs/pipeline.md).

## Data model

```mermaid
erDiagram
  dim_date ||--o{ fact_recon_result : ""
  dim_merchant ||--o{ fact_recon_result : ""
  dim_break_type ||--o{ fact_recon_result : ""
  dim_date ||--o{ fact_transaction : ""
  dim_merchant ||--o{ fact_transaction : ""
  dim_date ||--o{ fact_settlement : ""
  dim_merchant ||--o{ fact_settlement : ""

  fact_recon_result {
    date as_of_date PK
    string txn_id PK
    int date_key FK
    bigint merchant_sk FK
    string break_type FK
    boolean is_final
    decimal amount_diff
  }
  fact_transaction {
    string txn_id PK
    int date_key FK
    bigint merchant_sk FK
    decimal amount
    int received_count
  }
  fact_settlement {
    string settlement_id PK
    string txn_id
    int date_key FK
    bigint merchant_sk FK
    date received_date
    decimal settled_amount
  }
  dim_merchant {
    bigint merchant_sk PK
    string merchant_id
    date valid_from
    date valid_to
  }
  dim_date {
    int date_key PK
    string fiscal_year
  }
  dim_break_type {
    string break_type PK
    boolean is_break
    int rule_order
  }
```

Keys are enforced by the writes and the checks, not by the database. Grain of every table:

| Table | One row per |
| --- | --- |
| `bronze.gateway_raw` | gateway record as received, duplicates and broken ones included |
| `bronze.settlement_raw` | line of a bank file |
| `bronze.ledger_raw` | ledger change |
| `bronze.merchants_raw` | merchant per daily file |
| `bronze.quarantine` (view) | bronze row that failed a check |
| `silver.transactions` | payment (`txn_id`) |
| `silver.settlement` | bank settlement line (`settlement_id`) |
| `silver.ledger` | ledger entry (`entry_id`), latest state |
| `silver.dim_merchant` | merchant per version (SCD2) |
| `gold.dim_date`, `gold.dim_break_type` | calendar day; recon outcome |
| `gold.dim_merchant` (view) | merchant per version, bank account masked |
| `gold.fact_transaction` | payment |
| `gold.fact_settlement` | bank settlement line |
| `gold.fact_recon_result` | payment per recon run (`as_of_date`) |
| `gold.recon_latest` (view) | payment, outcome from its latest run |
| `gold.recon_published` (view) | payment, latest outcome up to the last date that passed the checks |
| `gold.recon_breaks` (view) | published break, with rupee value and age |
| `gold.recon_status` (view) | as-of date that was checked |
| `ops.job_run` | job task attempt |
| `ops.dq_result` | check per run per as-of date |

## Design decisions

**A late bank file must not create false breaks or count twice.** The file for day D is due on D+1 but can come 3 days later. Each run re-checks the last 4 payment dates, and only counts bank lines that had arrived by the run's date. After that the outcome is final. I rejected checking each day once (every late file would stay a break) and re-checking everything daily (cost grows forever).

**A resolved break gets a new row, the old one stays.** If a payment was missing on the 12th and settled on the 13th, finance can see both. A rerun replaces only its own date with `replaceWhere`. Updating in place would be a smaller table with no history.

**Match on payment id, then on rupees within 0.01.** The comparison is bank INR against ledger INR, so a dollar payment needs no rate from me. Anything above one paisa is a real difference, including a wrong FX rate.

**Ledger changes are applied by commit time, not by arrival.** One file can insert, correct and post the same entry. I keep the last change per entry, and MERGE only applies it if it's newer than what's stored. Deletes stay as tombstones; a hard delete would let an older change bring the row back.

**Only broken numbers stop the report.** Wrong keys, or a payment lost in a join, fail the job. A late bank file or a double booking only warns. The check I trust most is the balance: every payment in the window has exactly one result. A join that drops rows passes every column check and fails this one.

**Finance reads published results, never the latest run.** The recon writes before the checks run, so a bad day would be visible for a while. The dashboard views stop at the last date that passed.

**The ledger feed is simulated.** The generator writes change files in the shape AWS DMS produces. That's enough to test ordering, updates and deletes. Real log-based CDC would add a live database, log retention and slot handling, and a delay to monitor.

**Plain PySpark on Lakeflow Jobs.** Declarative pipelines would hide the MERGE logic I wanted to write and test. Airflow makes sense when several systems have to be coordinated; everything here is in one workspace.

## Running it

Tests need Python 3.12 (through [uv](https://docs.astral.sh/uv/)) and Java 17:

```
uv sync
uv run ruff check .
uv run pytest
```

On Windows the Delta tests are skipped, because local Spark can't write files there without `winutils.exe`. CI runs them on Linux.

The whole pipeline, on your own Databricks Free Edition workspace. Create the catalogs `payflow_dev` and `payflow_prod` in Catalog Explorer first, and the groups `payflow_engineers` (with yourself in it), `payflow_analysts_dev` and `payflow_analysts` in the workspace settings. Then:

```
databricks auth login --host https://<workspace-url> --profile payflow
databricks bundle deploy -t dev -p payflow

uv run python -m generator.run --days 17
databricks fs cp -r data/landing dbfs:/Volumes/payflow_dev/landing/files -p payflow

databricks bundle run bronze_job -t dev -p payflow
databricks bundle run silver_job -t dev -p payflow
databricks bundle run backfill_job -t dev -p payflow --params from_date=2026-12-02,to_date=2026-12-21
```

Run `governance_job` as well if you want the masks and analyst grants. The dashboard is then under Dashboards as "PayFlow reconciliation (dev)". The daily run, repairs, releases and access are in the [runbook](project-docs/runbook.md).

## Incidents

Things that really broke while I built this, each with cause and fix: [project-docs/incidents](project-docs/incidents/README.md). The one I'd read first is [the ledger that was one row off](project-docs/incidents/2026-12-12-generator-rewrote-landed-file.md).

## Cost

₹0. No card is attached to anything.

| 10 to 20 December 2026, dev and prod | |
| --- | --- |
| Runs I started | 47 (40 succeeded; several of the failures were break tests) |
| Total run time | 2 h 44 min |
| First daily run on prod, loading all 17 days | 10.5 min |
| Backfill of 20 dates on prod | 13.3 min |

How it stays inside the Free Edition limits:

- Every job is bounded: streams use `availableNow`, so they process what's waiting and stop.
- At most 4 tasks run at the same time; the limit is 5. The backfill runs one date at a time.
- Every schedule is deployed paused, and a test checks it.
- The dashboard has no refresh schedule, and the SQL warehouse stops after 10 idle minutes.
- CI runs on GitHub's free runners for public repos and holds no credentials.

Going over the quota pauses compute for the day; it never bills. On a paid workspace the same design would be charged for serverless job time, SQL warehouse uptime and storage. The warehouse is the one to watch, because it also charges while idle until it stops.

## Limits

- Synthetic data, about 2,000 payments a weekday. Nothing here proves performance at scale.
- The daily schedule is paused, so runs so far were started by hand. Nothing alerts if a run never starts.
- I haven't tested an analyst being refused silver; that needs a second user. Masks and grants themselves are tested.
- The as-of cut applies to bank files only. Replaying an old date uses the gateway and ledger as they are today.
- Dev and prod are two catalogs in one workspace, and jobs run as me. A company would use separate workspaces and a service principal.

## What I'd do next

- Alert when no daily run has finished by a set time.
- Run the four bronze sources in one task, and the same for silver. Starting tasks is a large part of a 10-minute run on data this small.
- Feed the ledger from a real Postgres through Debezium.
- For 100 times the volume: cluster the silver and fact tables so MERGE reads fewer files, have silver count resent payments without scanning all of bronze, limit the uniqueness check to the dates a run touched, and switch Auto Loader from listing folders to file events.
