"""The daily and backfill jobs as deployed: order, parameters, limits. Plus the
backfill planner notebook, run here with a stand-in for dbutils."""

import runpy
from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[2]


def _job(name):
    data = yaml.safe_load((ROOT / "resources" / f"{name}.yml").read_text(encoding="utf-8"))
    return data["resources"]["jobs"][name]


def test_daily_job_runs_the_layers_in_order():
    tasks = {t["task_key"]: t for t in _job("daily_job")["tasks"]}
    assert tasks["bronze"]["run_job_task"]["job_id"] == "${resources.jobs.bronze_job.id}"
    assert tasks["silver"]["depends_on"] == [{"task_key": "bronze"}]
    assert tasks["gold"]["depends_on"] == [{"task_key": "silver"}]
    gold = tasks["gold"]["run_job_task"]
    assert gold["job_id"] == "${resources.jobs.gold_job.id}"
    assert gold["job_parameters"] == {"as_of": "{{job.parameters.as_of}}", "backfill_from": ""}


def test_daily_schedule_is_7am_india_and_paused():
    job = _job("daily_job")
    assert job["schedule"] == {
        "quartz_cron_expression": "0 0 7 * * ?",
        "timezone_id": "Asia/Kolkata",
        "pause_status": "PAUSED",  # zero-cost rule: no idle daily runs on generated data
    }
    assert job["max_concurrent_runs"] == 1


def test_backfill_loops_one_date_at_a_time_then_checks_the_last():
    tasks = {t["task_key"]: t for t in _job("backfill_job")["tasks"]}
    loop = tasks["recon_each_date"]["for_each_task"]
    assert loop["inputs"] == "{{tasks.plan_dates.values.dates}}"
    assert loop["concurrency"] == 1  # same Delta tables for every date
    params = loop["task"]["spark_python_task"]["parameters"]
    assert params[params.index("--as-of") + 1] == "{{input}}"
    dq = tasks["dq_check"]
    assert dq["depends_on"] == [{"task_key": "recon_each_date"}]
    dq_params = dq["spark_python_task"]["parameters"]
    assert dq_params[dq_params.index("--as-of") + 1] == "{{job.parameters.to_date}}"
    assert dq["max_retries"] == 0 and dq["disable_auto_optimization"] is True
    # notebook tasks on serverless don't get the job environment
    assert "environment_key" not in tasks["plan_dates"]


class FakeDbutils:
    def __init__(self, **widgets):
        outer = self
        self.values = {}

        class Widgets:
            def get(self, name):
                return widgets[name]

        class TaskValues:
            def set(self, key, value):
                outer.values[key] = value

        class Jobs:
            taskValues = TaskValues()  # noqa: N815 - the dbutils name

        self.widgets, self.jobs = Widgets(), Jobs()


def _plan(**widgets):
    fake = FakeDbutils(**widgets)
    runpy.run_path(str(ROOT / "notebooks" / "plan_dates.py"), init_globals={"dbutils": fake})
    return fake.values["dates"]


def test_plan_dates_lists_every_day_oldest_first():
    dates = _plan(from_date="2026-12-30", to_date="2027-01-02")
    assert dates == ["2026-12-30", "2026-12-31", "2027-01-01", "2027-01-02"]
    assert len(_plan(from_date="2026-12-02", to_date="2026-12-21")) == 20


def test_plan_dates_refuses_a_reversed_range():
    with pytest.raises(ValueError, match="after"):
        _plan(from_date="2026-12-21", to_date="2026-12-02")


def test_plan_dates_needs_no_project_code():
    # it runs without the recon wheel on serverless
    src = (ROOT / "notebooks" / "plan_dates.py").read_text(encoding="utf-8")
    assert "import recon" not in src and "from recon" not in src
