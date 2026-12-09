# PayFlow Payments Reconciliation Lakehouse

Daily batch pipeline that reconciles payment gateway, bank settlement and ledger data, and flags every mismatch with a reason.

It runs on Databricks Free Edition (serverless, Delta, Unity Catalog) and costs nothing to run. The logic is a Python package tested locally with PySpark and pytest; Databricks only runs it.

Work in progress.

## Sources

| Source | Shape | Arrives |
| --- | --- | --- |
| Payment gateway | authorized transactions, JSON | hourly |
| Bank settlement | one CSV per day | daily, often 1–3 days late |
| Internal ledger | change files (insert / update / delete), DMS output format | daily |

All three are synthetic. A generator writes them with known problems injected (duplicates, late files, amount differences, deletes) plus a ground-truth file, so I can score how well the reconciliation classifies breaks.

## Layout

```
src/recon/   pipeline code: ingestion, transforms, quality, reconcile, utils
conf/        dev.yml, prod.yml (catalog, schemas, volume paths per environment)
tests/       unit tests (pytest + chispa, local Spark)
generator/   synthetic data generator
notebooks/   thin entry points that call src/recon
resources/   Databricks Asset Bundle job definitions
```

## Running the tests

Needs Python 3.12 (via uv) and Java 17.

```
uv sync
uv run ruff check .
uv run pytest
```

## Why Databricks Free Edition

I wanted the project to cost nothing to build and keep running. Free Edition gives me real Databricks: serverless jobs, Delta, Auto Loader with `availableNow`, Unity Catalog and dashboards. Landing files and checkpoints live in Unity Catalog volumes. Every path and catalog name comes from `conf/`, so nothing environment-specific is hardcoded in the pipeline code.
