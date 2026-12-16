"""The bundle (what gets created in the workspace) and conf/ (what the code reads)
both name the catalog, schemas and volumes. If they drift, jobs write to a
schema that doesn't exist, so these tests keep them in step."""

import re
from pathlib import Path

import pytest
import yaml

from recon.utils.config import load_config

ROOT = Path(__file__).resolve().parents[2]
REF = re.compile(r"\$\{resources\.schemas\.(\w+)\.name\}")


def _bundle():
    return yaml.safe_load((ROOT / "databricks.yml").read_text(encoding="utf-8"))


def _resources():
    return yaml.safe_load((ROOT / "resources" / "catalog.yml").read_text(encoding="utf-8"))[
        "resources"
    ]


@pytest.mark.parametrize("env", ["dev", "prod"])
def test_target_catalog_matches_conf(env):
    target = _bundle()["targets"][env]
    assert target["variables"]["catalog"] == load_config(env)["catalog"]


@pytest.mark.parametrize("env", ["dev", "prod"])
def test_bundle_schemas_match_conf(env):
    bundle_schemas = {s["name"] for s in _resources()["schemas"].values()}
    assert bundle_schemas == set(load_config(env)["schemas"].values())


@pytest.mark.parametrize("env", ["dev", "prod"])
def test_every_conf_volume_is_created_by_the_bundle(env):
    cfg = load_config(env)
    res = _resources()
    created = set()
    for vol in res["volumes"].values():
        schema_key = REF.fullmatch(vol["schema_name"]).group(1)
        schema = res["schemas"][schema_key]["name"]
        created.add(f"/Volumes/{cfg['catalog']}/{schema}/{vol['name']}")
    assert set(cfg["storage"].values()) <= created


def test_silver_job_has_one_task_per_silver_table():
    from recon.transforms.silver import SILVER

    job = yaml.safe_load((ROOT / "resources" / "silver_job.yml").read_text(encoding="utf-8"))
    tasks = job["resources"]["jobs"]["silver_job"]["tasks"]
    tables = {t["spark_python_task"]["parameters"][1] for t in tasks}
    assert tables == set(SILVER)
    assert len(tasks) <= 5  # Free Edition runs at most 5 tasks at once


def test_gold_job_passes_the_as_of_parameters_through():
    job = yaml.safe_load((ROOT / "resources" / "gold_job.yml").read_text(encoding="utf-8"))
    gold = job["resources"]["jobs"]["gold_job"]
    assert {p["name"]: p["default"] for p in gold["parameters"]} == {
        "as_of": "",
        "backfill_from": "",
    }
    params = gold["tasks"][0]["spark_python_task"]["parameters"]
    assert params[params.index("--as-of") + 1] == "{{job.parameters.as_of}}"
    assert params[params.index("--backfill-from") + 1] == "{{job.parameters.backfill_from}}"


def test_dq_runs_after_gold_and_reads_the_same_as_of():
    job = yaml.safe_load((ROOT / "resources" / "gold_job.yml").read_text(encoding="utf-8"))
    tasks = {t["task_key"]: t for t in job["resources"]["jobs"]["gold_job"]["tasks"]}
    assert tasks["dq_check"]["depends_on"] == [{"task_key": "gold_recon"}]
    # serverless auto-optimization retries a failed task even with max_retries 0
    assert tasks["dq_check"]["max_retries"] == 0
    assert tasks["dq_check"]["disable_auto_optimization"] is True
    params = tasks["dq_check"]["spark_python_task"]["parameters"]
    assert params[params.index("--as-of") + 1] == "{{job.parameters.as_of}}"
    assert (ROOT / "conf" / "dq.yml").exists()  # synced with conf/ to the workspace


def _jobs():
    jobs = {}
    for path in (ROOT / "resources").glob("*_job.yml"):
        jobs.update(yaml.safe_load(path.read_text(encoding="utf-8"))["resources"]["jobs"])
    return jobs


def test_prod_deploys_only_from_main():
    # production mode + git.branch makes `bundle deploy -t prod` fail on any
    # other branch, so prod only gets code that was merged after CI passed
    prod = _bundle()["targets"]["prod"]
    assert prod["mode"] == "production"
    assert prod["git"]["branch"] == "main"


def test_prod_root_path_has_no_hardcoded_user():
    root = _bundle()["targets"]["prod"]["workspace"]["root_path"]
    assert "${workspace.current_user.userName}" in root
    assert "@" not in root.replace("${workspace.current_user.userName}", "")


def test_dev_is_not_production_mode():
    assert _bundle()["targets"]["dev"].get("mode") != "production"


def test_every_schedule_is_paused():
    # zero-cost rule: nothing runs on its own until I unpause it on purpose
    schedules = {name: job["schedule"] for name, job in _jobs().items() if "schedule" in job}
    assert schedules, "expected at least the daily job to have a schedule"
    assert {s["pause_status"] for s in schedules.values()} == {"PAUSED"}


def test_only_the_daily_job_schedules_pipeline_work():
    # a second schedule on a layer job could run it twice at the same time
    scheduled = {name for name, job in _jobs().items() if "schedule" in job}
    assert scheduled <= {"daily_job", "smoke_job"}
