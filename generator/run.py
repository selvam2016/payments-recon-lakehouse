"""Generate PayFlow source files on the laptop.

    uv run python -m generator.run --days 1
    uv run python -m generator.run --days 30 --as-of 2026-12-10

Output (under --out, default data/, which git ignores):
    landing/        same layout as /Volumes/payflow_<env>/landing/files; this is what gets uploaded
    ground_truth/   expected outcome for every transaction, every merchant change,
                    every injected ledger change and the final ledger
    manifest.csv    every file with its business date and the date it "arrives"
    summary.json    counts and achieved rates
"""

import argparse
import json
import shutil
import sys
from dataclasses import dataclass, replace
from datetime import date, datetime, time, timedelta
from decimal import ROUND_HALF_UP, Decimal
from pathlib import Path

import numpy as np
from faker import Faker

from generator.config import DEFAULT_CONFIG, PROBLEMS, GeneratorConfig, load_generator_config
from generator.ledger_cdc import LedgerChanges, build_ledger_changes
from generator.merchants import (
    apply_daily_changes,
    initial_merchants,
    merchant_weights,
    snapshot,
)
from generator.transactions import IST, DayData
from generator.transactions import generate_day as _generate_day
from generator.writers import (
    write_csv,
    write_json_lines,
    write_ledger_final,
    write_ledger_parquet,
)

SETTLEMENT_COLUMNS = [
    "settlement_id",
    "txn_id",
    "merchant_id",
    "txn_date",
    "settlement_date",
    "settled_amount",
    "settlement_currency",
    "original_amount",
    "original_currency",
    "fx_rate",
    "bank_ref",
]
MERCHANT_COLUMNS = [
    "merchant_id",
    "merchant_name",
    "mcc",
    "city",
    "bank_account",
    "ifsc",
    "updated_at",
]
TRUTH_COLUMNS = [
    "txn_id",
    "business_date",
    "merchant_id",
    "expected_outcome",
    "injected_problem",
    "detail",
]
CHANGE_COLUMNS = ["merchant_id", "change_date", "attribute", "old_value", "new_value"]
LEDGER_FULL_LOAD = "ledger/full_load/LOAD00000001.parquet"
LEDGER_SCENARIO_COLUMNS = ["change_date", "entry_id", "txn_id", "scenario", "detail"]


@dataclass
class Dataset:
    cfg: GeneratorConfig
    days: list[DayData]
    ledger: LedgerChanges


def generate(cfg: GeneratorConfig) -> Dataset:
    """Build every day in memory. Nothing is written here, so tests can check
    the data itself without touching disk."""
    fake = Faker("en_IN")
    fake.seed_instance(cfg.seed)
    merchants = initial_merchants(
        cfg.merchants, fake, np.random.default_rng(cfg.seed), cfg.start_date
    )
    weights = merchant_weights(cfg.merchants)
    fx = Decimal(str(cfg.usd_inr_start))
    days = []
    for i in range(cfg.days):
        day = cfg.start_date + timedelta(days=i)
        # one generator per day, seeded by (seed, date): a day's numbers don't
        # depend on how many random numbers earlier days happened to use
        rng = np.random.default_rng([cfg.seed, day.toordinal()])
        changes = []
        if i > 0:
            fake.seed_instance(f"{cfg.seed}-{day.isoformat()}")
            changes = apply_daily_changes(merchants, fake, rng, day, cfg.merchant_changes_per_week)
            fx = (fx * Decimal(str(1 + rng.normal(0, 0.002)))).quantize(
                Decimal("0.0001"), rounding=ROUND_HALF_UP
            )
        data = _generate_day(cfg, day, i + 1, merchants, weights, fx, rng)
        data.merchant_changes = changes
        data.merchants_snapshot = snapshot(merchants)
        days.append(data)
    return Dataset(cfg, days, build_ledger_changes(cfg, days))


def ground_truth_rows(ds: Dataset) -> list[dict]:
    rows = []
    for d in ds.days:
        for t in d.txns:
            rows.append(
                {
                    "txn_id": t.txn_id,
                    "business_date": d.business_date.isoformat(),
                    "merchant_id": t.merchant_id,
                    "expected_outcome": d.expected_outcome(t),
                    "injected_problem": t.problem or "",
                    "detail": t.detail,
                }
            )
        rows.extend(d.malformed)
    return rows


def planned_files(ds: Dataset) -> list[dict]:
    """Every landing file with the day it shows up. Gateway and merchant files
    land on their business date, the bank file for D on D+1 (or later), and the
    ledger full load the morning after the first day."""
    files = []
    for d in ds.days:
        iso = d.business_date.isoformat()
        for hour, records in d.gateway_by_hour.items():
            if records:
                files.append(
                    {
                        "path": f"gateway/{iso}/gateway_{iso}_{hour:02d}.json",
                        "source": "gateway",
                        "business_date": d.business_date,
                        "arrival_date": d.business_date,
                        "rows": len(records),
                        "content": ("json", records),
                    }
                )
        files.append(
            {
                "path": f"merchants/merchants_{iso}.csv",
                "source": "merchants",
                "business_date": d.business_date,
                "arrival_date": d.business_date,
                "rows": len(d.merchants_snapshot),
                "content": ("csv", d.merchants_snapshot, MERCHANT_COLUMNS),
            }
        )
        # The bank drops each file into a folder named after the day it delivered
        # it. That's the only place the delivery date exists: settlement_date in
        # the file is always D+1, even when the file itself comes days late.
        arrival = d.business_date + timedelta(days=1 + d.settlement_late_days)
        files.append(
            {
                "path": f"settlement/received={arrival.isoformat()}/settlement_{iso}.csv",
                "source": "settlement",
                "business_date": d.business_date,
                "arrival_date": arrival,
                "rows": len(d.settlement_rows),
                "content": ("csv", d.settlement_rows, SETTLEMENT_COLUMNS),
            }
        )
    first = ds.days[0]
    load_time = datetime.combine(first.business_date + timedelta(days=1), time(2), tzinfo=IST)
    # The full load is day 1. Every later day reaches the ledger through a
    # change file (see ledger_cdc.py).
    ledger = [{"Op": "I", "commit_ts": load_time, **row} for row in first.ledger_rows]
    files.append(
        {
            "path": LEDGER_FULL_LOAD,
            "source": "ledger",
            "business_date": first.business_date,
            "arrival_date": first.business_date + timedelta(days=1),
            "rows": len(ledger),
            "content": ("parquet", ledger),
        }
    )
    for cf in ds.ledger.files:
        # DMS names change files after the time it writes them: yyyymmdd-hhmmssfff
        name = cf.export_ts.strftime("%Y%m%d-%H%M%S") + "000.parquet"
        files.append(
            {
                "path": f"ledger/changes/{cf.business_date.isoformat()}/{name}",
                "source": "ledger",
                "business_date": cf.business_date,
                "arrival_date": cf.export_ts.date(),
                "rows": len(cf.rows),
                "content": ("parquet", cf.rows),
            }
        )
    return files


def prepare_out_dir(out: Path) -> None:
    """Replace a previous run's output, but never wipe a folder this script
    didn't create (no manifest.csv = not ours)."""
    if not out.exists():
        out.mkdir(parents=True)
        return
    if (out / "manifest.csv").exists():
        for name in ("landing", "ground_truth"):
            shutil.rmtree(out / name, ignore_errors=True)
        for name in ("manifest.csv", "summary.json"):
            (out / name).unlink(missing_ok=True)
    elif any(out.iterdir()):
        raise SystemExit(f"{out} has files the generator didn't write; use an empty folder")


def write_outputs(ds: Dataset, out: Path, as_of: date | None = None) -> dict:
    """Write files that have arrived by as_of (all of them when as_of is None).

    Ground truth always covers the whole run: it's the end state the recon
    should reach once every late file is in.
    """
    prepare_out_dir(out)
    landing = out / "landing"
    manifest = []
    for f in planned_files(ds):
        arrived = as_of is None or f["arrival_date"] <= as_of
        if arrived:
            kind, *payload = f["content"]
            target = landing / f["path"]
            if kind == "json":
                write_json_lines(target, payload[0])
            elif kind == "csv":
                write_csv(target, payload[0], payload[1])
            else:
                write_ledger_parquet(target, payload[0])
        manifest.append(
            {
                "path": f["path"],
                "source": f["source"],
                "business_date": f["business_date"].isoformat(),
                "arrival_date": f["arrival_date"].isoformat(),
                "rows": f["rows"],
                "written": "yes" if arrived else "no",
            }
        )
    write_csv(out / "manifest.csv", manifest, list(manifest[0]))
    write_csv(out / "ground_truth" / "transactions.csv", ground_truth_rows(ds), TRUTH_COLUMNS)
    changes = [
        {
            "merchant_id": c.merchant_id,
            "change_date": c.change_date.isoformat(),
            "attribute": c.attribute,
            "old_value": c.old_value,
            "new_value": c.new_value,
        }
        for d in ds.days
        for c in d.merchant_changes
    ]
    write_csv(out / "ground_truth" / "merchant_changes.csv", changes, CHANGE_COLUMNS)
    write_csv(
        out / "ground_truth" / "ledger_changes.csv", ds.ledger.scenarios, LEDGER_SCENARIO_COLUMNS
    )
    write_ledger_final(out / "ground_truth" / "ledger_final.parquet", ds.ledger.final_rows)
    summary = summarize(ds, manifest, as_of)
    (out / "summary.json").write_text(
        json.dumps(summary, indent=2, sort_keys=True) + "\n", encoding="utf-8", newline="\n"
    )
    return summary


def summarize(ds: Dataset, manifest: list[dict], as_of: date | None) -> dict:
    txns = [t for d in ds.days for t in d.txns]
    n = len(txns)
    problems = {p: sum(t.problem == p for t in txns) for p in PROBLEMS}
    late = [d for d in ds.days if d.settlement_late_days]
    malformed = sum(len(d.malformed) for d in ds.days)
    change_day = ds.cfg.start_date + timedelta(days=ds.cfg.schema_change_day - 1)
    return {
        "seed": ds.cfg.seed,
        "first_day": ds.days[0].business_date.isoformat(),
        "last_day": ds.days[-1].business_date.isoformat(),
        "as_of": as_of.isoformat() if as_of else None,
        "transactions": n,
        "gateway_records": sum(len(r) for d in ds.days for r in d.gateway_by_hour.values()),
        "problems": {
            p: {"count": c, "rate": round(c / n, 5), "target": ds.cfg.problem_rates[p]}
            for p, c in problems.items()
        },
        "malformed_records": malformed,
        "late_settlement_files": {
            d.business_date.isoformat(): d.settlement_late_days for d in late
        },
        "merchant_changes": sum(len(d.merchant_changes) for d in ds.days),
        "gateway_channel_field_from": change_day.isoformat()
        if ds.cfg.schema_change_day <= ds.cfg.days
        else None,
        "ledger_change_files": len(ds.ledger.files),
        "ledger_changes": {
            op: sum(r["Op"] == op for f in ds.ledger.files for r in f.rows) for op in "IUD"
        },
        "ledger_scenarios": {
            k: sum(s["scenario"] == k for s in ds.ledger.scenarios)
            for k in ("status_update", "amount_correction", "double_booking")
        },
        "ledger_final_rows": len(ds.ledger.final_rows),
        "files_written": sum(m["written"] == "yes" for m in manifest),
        "files_not_arrived_yet": sum(m["written"] == "no" for m in manifest),
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Generate PayFlow source files")
    parser.add_argument("--config", type=Path, default=DEFAULT_CONFIG)
    parser.add_argument("--out", type=Path, default=Path("data"))
    parser.add_argument("--days", type=int, help="override days in the config")
    parser.add_argument("--seed", type=int, help="override seed in the config")
    parser.add_argument(
        "--as-of",
        type=date.fromisoformat,
        help="only write files that have arrived by this date (YYYY-MM-DD)",
    )
    args = parser.parse_args(argv)

    cfg = load_generator_config(args.config)
    if args.days is not None:
        cfg = replace(cfg, days=args.days)
    if args.seed is not None:
        cfg = replace(cfg, seed=args.seed)

    ds = generate(cfg)
    s = write_outputs(ds, args.out, args.as_of)
    print(f"{s['first_day']} to {s['last_day']}, seed {s['seed']}, as of {s['as_of'] or 'all'}")
    print(f"transactions: {s['transactions']}, gateway records: {s['gateway_records']}")
    for p, v in s["problems"].items():
        print(f"  {p}: {v['count']} ({v['rate']:.2%}, target {v['target']:.2%})")
    print(f"  malformed records: {s['malformed_records']}")
    print(f"  late settlement files: {s['late_settlement_files'] or 'none'}")
    print(f"  merchant changes: {s['merchant_changes']}")
    ops = s["ledger_changes"]
    print(
        f"ledger change files: {s['ledger_change_files']} "
        f"(I {ops['I']}, U {ops['U']}, D {ops['D']}); final ledger rows: {s['ledger_final_rows']}"
    )
    print(f"files written: {s['files_written']}, not arrived yet: {s['files_not_arrived_yet']}")
    print(f"output: {args.out.resolve()}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
