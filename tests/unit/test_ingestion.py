"""Auto Loader (cloudFiles) only exists on Databricks, so locally I test the parts
that don't need it: path helpers and the ingest metadata columns."""

from recon.ingestion.autoloader import add_ingest_metadata
from recon.utils.config import checkpoint_path, landing_path, load_config


def test_landing_and_checkpoint_paths_stay_in_env_volumes():
    cfg = load_config("dev")
    assert landing_path(cfg, "gateway") == "/Volumes/payflow_dev/landing/files/gateway"
    assert checkpoint_path(cfg, "bronze_gateway") == (
        "/Volumes/payflow_dev/ops/checkpoints/bronze_gateway"
    )


def test_ingest_metadata_records_source_file(spark, tmp_path):
    f = tmp_path / "gateway_2026-12-01_00.json"
    f.write_text('{"txn_id": "T1", "amount": 10.5}\n{"txn_id": "T2", "amount": 3.0}\n')

    df = add_ingest_metadata(spark.read.json(str(f)))
    rows = df.collect()

    assert {"txn_id", "amount", "_source_file", "_ingested_at"} <= set(df.columns)
    assert len(rows) == 2
    assert all(r["_source_file"].endswith("gateway_2026-12-01_00.json") for r in rows)
    assert all(r["_ingested_at"] is not None for r in rows)
