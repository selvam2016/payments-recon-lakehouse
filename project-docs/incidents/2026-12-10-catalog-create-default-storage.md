# Bundle deploy fails creating the catalog on Free Edition

**Date:** 10 Dec 2026 · **Step:** 2 (workspace setup) · **Impact:** first dev deploy created the job but no catalog, schemas or volumes.

## Symptom

```
Error: cannot create resources.catalogs.payflow: Metastore storage root URL does not exist.
Default Storage is enabled in your account. You can use the UI to create a new catalog
using Default Storage, or please provide a storage location for the catalog. (400 INVALID_STATE)
```

Every schema and volume then failed with `dependency failed: resources.catalogs.payflow`. The smoke job was created anyway, because it doesn't reference the catalog.

## Cause

My bundle defined the catalog as a resource. On Free Edition the metastore has no storage root; managed data goes to Default Storage instead. The catalogs API (what the bundle calls) needs either a metastore root or an explicit storage location, and Free Edition gives you neither. Only the UI can create a catalog on Default Storage. The two catalogs already in the workspace (`raw`, `analytics`) were made that way.

## Fix

- Removed the catalog from `resources/catalog.yml`; schemas and volumes now use `${var.catalog}` directly.
- Created `payflow_dev` and `payflow_prod` once in Catalog Explorer. Documented as a one-time step in the README.
- Redeployed: schemas and volumes created inside the existing catalog.

## What I took from it

Partial deploys happen: resources without a dependency on the failed one still get created, so after a failed deploy I check what exists before rerunning. Keeping the catalog out of the bundle also means `bundle destroy` can't drop a whole catalog of data by accident.
