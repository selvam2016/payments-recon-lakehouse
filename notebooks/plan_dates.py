# Databricks notebook source
# Backfill planner: turns from_date and to_date into the list of as-of dates the
# for-each task loops over. A notebook (not a script) because it hands the list
# to the next task as a task value, which needs dbutils. Standard library only:
# on serverless a notebook task doesn't get the job's environment, so the recon
# wheel isn't installed here.

import json
from datetime import date, timedelta

first = date.fromisoformat(dbutils.widgets.get("from_date").strip())  # noqa: F821 - notebook global
last = date.fromisoformat(dbutils.widgets.get("to_date").strip())  # noqa: F821
if first > last:
    raise ValueError(f"from_date {first} is after to_date {last}")
dates = [(first + timedelta(days=i)).isoformat() for i in range((last - first).days + 1)]
dbutils.jobs.taskValues.set(key="dates", value=dates)  # noqa: F821
print(f"{len(dates)} as-of dates: {json.dumps(dates)}")
