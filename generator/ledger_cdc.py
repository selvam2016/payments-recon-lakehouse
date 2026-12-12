"""Daily ledger change files in DMS output shape: Op (I/U/D), commit_ts, row values.

The full load is the ledger on day 1. From day 2, each change file holds what
changed that day: new bookings (I), later edits to bookings (U, the full row
after the change) and hard deletes (D, the row as it was). Applying everything
in commit_ts order gives the final ledger, which is what the step 3 ground
truth already assumes. Applying it in any other order gives a wrong ledger.
"""

from dataclasses import dataclass
from datetime import date, datetime, time, timedelta
from decimal import Decimal

import numpy as np

from generator.config import GeneratorConfig
from generator.transactions import IST, DayData, money

# own random stream per day, separate from the one that builds transactions,
# so adding change files didn't alter a single byte of the step 3 files
CDC_STREAM = 4


@dataclass
class ChangeFile:
    business_date: date
    export_ts: datetime  # when the change file is written: 02:00 the next morning
    rows: list[dict]  # Op, commit_ts, then the ledger columns, in commit order


@dataclass
class LedgerChanges:
    files: list[ChangeFile]
    scenarios: list[dict]  # what was injected, for the ground truth
    final_rows: list[dict]  # the ledger once every change is applied


def export_time(day: date) -> datetime:
    return datetime.combine(day + timedelta(days=1), time(2), tzinfo=IST)


def _office_time(day: date, rng: np.random.Generator) -> datetime:
    """Back-office edits happen in working hours (09:00 to 18:00)."""
    start = datetime.combine(day, time(9), tzinfo=IST)
    return start + timedelta(seconds=int(rng.integers(0, 9 * 3600)))


def _wrong_amount(amount: Decimal, rng: np.random.Generator) -> Decimal:
    factor = rng.uniform(0.5, 0.95) if rng.random() < 0.5 else rng.uniform(1.05, 2.0)
    return money(amount * Decimal(str(round(factor, 4))))


def build_ledger_changes(cfg: GeneratorConfig, days: list[DayData]) -> LedgerChanges:
    live = {r["entry_id"]: dict(r) for r in days[0].ledger_rows}  # entry_id -> current row
    files: list[ChangeFile] = []
    scenarios: list[dict] = []
    to_delete: list[dict] = []  # yesterday's extra bookings, deleted today

    for d in days[1:]:
        day = d.business_date
        rng = np.random.default_rng([cfg.seed, day.toordinal(), CDC_STREAM])
        n_status = int(rng.poisson(cfg.ledger_status_updates))
        n_fix = int(rng.poisson(cfg.ledger_amount_corrections))
        n_double = int(rng.poisson(cfg.ledger_double_bookings))
        last_day = d is days[-1]
        events: list[tuple[datetime, str, dict]] = []

        # 1. delete the extra entries booked by mistake yesterday
        for extra in to_delete:
            events.append((_office_time(day, rng), "D", dict(live.pop(extra["entry_id"]))))
        to_delete = []

        # 2. earlier bookings move to POSTED (only rows from previous days)
        booked = sorted(eid for eid, r in live.items() if r["status"] == "BOOKED")
        for idx in sorted(rng.choice(len(booked), size=min(n_status, len(booked)), replace=False)):
            ts = _office_time(day, rng)
            row = dict(live[booked[idx]], status="POSTED", updated_at=ts)
            live[row["entry_id"]] = row
            events.append((ts, "U", row))
            scenarios.append(_scenario(day, row, "status_update", "BOOKED -> POSTED"))

        # 3. today's bookings; a few get a wrong amount fixed later or a twin entry.
        # Only bookings before 20:00, so every follow-up lands before the 02:00 export.
        todays = [dict(r) for r in d.ledger_rows]
        early = [i for i, r in enumerate(todays) if r["booked_at"].time() < time(20)]
        picked = rng.choice(len(early), size=min(n_fix + n_double, len(early)), replace=False)
        fixes = {early[i] for i in picked[:n_fix]}
        doubles = {early[i] for i in picked[n_fix:]}
        next_entry = len(todays) + 1
        ymd = day.strftime("%Y%m%d")

        for i, row in enumerate(todays):
            live[row["entry_id"]] = row
            if i not in fixes:
                events.append((row["booked_at"], "I", row))
            else:
                wrong = _wrong_amount(row["amount_inr"], rng)
                events.append((row["booked_at"], "I", dict(row, amount_inr=wrong)))
                fixed_at = row["booked_at"] + timedelta(minutes=int(rng.integers(5, 91)))
                final = dict(row, updated_at=fixed_at)
                events.append((fixed_at, "U", final))
                detail = f"booked {wrong}, corrected to {row['amount_inr']}"
                if rng.random() < 0.5:  # and sometimes posted later the same evening
                    posted_at = fixed_at + timedelta(minutes=int(rng.integers(10, 61)))
                    final = dict(final, status="POSTED", updated_at=posted_at)
                    events.append((posted_at, "U", final))
                    detail += ", then posted"
                live[row["entry_id"]] = final
                scenarios.append(_scenario(day, final, "amount_correction", detail))

            if i in doubles:
                ts = row["booked_at"] + timedelta(minutes=int(rng.integers(1, 11)))
                extra = dict(
                    row, entry_id=f"LE-{ymd}-{next_entry:06d}", booked_at=ts, updated_at=ts
                )
                next_entry += 1
                live[extra["entry_id"]] = extra
                events.append((ts, "I", extra))
                if last_day:  # no tomorrow in this run: delete it the same evening
                    gone = ts + timedelta(minutes=int(rng.integers(60, 181)))
                    events.append((gone, "D", dict(live.pop(extra["entry_id"]))))
                    when = "the same day"
                else:
                    to_delete.append(extra)
                    when = (day + timedelta(days=1)).isoformat()
                scenarios.append(
                    _scenario(
                        day,
                        extra,
                        "double_booking",
                        f"extra entry for {row['entry_id']}, deleted {when}",
                    )
                )

        # DMS writes changes in commit order; sort is stable, so ties keep event order
        events.sort(key=lambda e: e[0])
        rows = [{"Op": op, "commit_ts": ts, **row} for ts, op, row in events]
        files.append(ChangeFile(day, export_time(day), rows))

    final_rows = [live[k] for k in sorted(live)]
    return LedgerChanges(files, scenarios, final_rows)


def _scenario(day: date, row: dict, kind: str, detail: str) -> dict:
    return {
        "change_date": day.isoformat(),
        "entry_id": row["entry_id"],
        "txn_id": row["txn_id"],
        "scenario": kind,
        "detail": detail,
    }
