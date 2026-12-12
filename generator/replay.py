"""Apply the ledger full load and change files and compare with the expected ledger.

    uv run python -m generator.replay --out data/month
    uv run python -m generator.replay --out data/month --order reverse
    uv run python -m generator.replay --out data/month --history LE-20261202-000124

This is the plain-Python version of what silver does in step 6: last change
per entry_id wins, ordered by commit_ts, and a D removes the row. Changing the
order shows why commit order matters.
"""

import argparse
import sys
from pathlib import Path

import numpy as np
import pyarrow.parquet as pq

CHANGE_COLUMNS = ("Op", "commit_ts")


def read_ledger_events(landing: Path) -> list[dict]:
    """Full load first, then change files by name (their names sort by write time)."""
    paths = sorted((landing / "ledger" / "full_load").glob("*.parquet"))
    paths += sorted((landing / "ledger" / "changes").rglob("*.parquet"))
    events = []
    for p in paths:
        events.extend(pq.read_table(p).to_pylist())
    return events


def apply_changes(events: list[dict], order: str = "commit", seed: int = 0) -> dict[str, dict]:
    if order == "commit":
        # stable sort: rows with the same commit_ts keep file order
        events = sorted(events, key=lambda e: e["commit_ts"])
    elif order == "reverse":
        events = sorted(events, key=lambda e: e["commit_ts"], reverse=True)
    elif order == "shuffle":
        events = [events[i] for i in np.random.default_rng(seed).permutation(len(events))]
    else:
        raise ValueError(f"unknown order {order!r}")

    ledger: dict[str, dict] = {}
    for e in events:
        key = e["entry_id"]
        if e["Op"] == "D":
            ledger.pop(key, None)
        else:  # I and U both carry the full row after the change
            ledger[key] = {k: v for k, v in e.items() if k not in CHANGE_COLUMNS}
    return ledger


def compare(ledger: dict[str, dict], expected: list[dict]) -> dict[str, int]:
    want = {r["entry_id"]: r for r in expected}
    return {
        "expected_rows": len(want),
        "replayed_rows": len(ledger),
        "missing": len(want.keys() - ledger.keys()),
        "extra": len(ledger.keys() - want.keys()),
        "different": sum(ledger[k] != want[k] for k in want.keys() & ledger.keys()),
    }


def history(events: list[dict], entry_id: str) -> list[str]:
    """Every change to one entry, in commit order, as printable lines."""
    rows = sorted((e for e in events if e["entry_id"] == entry_id), key=lambda e: e["commit_ts"])
    return [
        f"{e['Op']}  {e['commit_ts']:%Y-%m-%d %H:%M:%S} UTC  {e['entry_id']}  {e['txn_id']}  "
        f"{e['amount_inr']}  {e['status']}"
        for e in rows
    ]


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Replay ledger change files")
    parser.add_argument("--out", type=Path, default=Path("data"))
    parser.add_argument("--order", choices=["commit", "reverse", "shuffle"], default="commit")
    parser.add_argument("--history", metavar="ENTRY_ID", help="print every change to one entry")
    args = parser.parse_args(argv)

    events = read_ledger_events(args.out / "landing")
    if args.history:
        lines = history(events, args.history)
        print("\n".join(lines) if lines else f"no changes for {args.history}")
        ops = {op: sum(e["Op"] == op for e in events) for op in "IUD"}
        print(f"all ledger rows read: I {ops['I']}, U {ops['U']}, D {ops['D']}")
        return 0
    expected = pq.read_table(args.out / "ground_truth" / "ledger_final.parquet").to_pylist()
    result = compare(apply_changes(events, args.order), expected)
    print(f"order: {args.order}, change rows read: {len(events)}")
    for k, v in result.items():
        print(f"  {k}: {v}")
    ok = result["missing"] == result["extra"] == result["different"] == 0
    print("ledger matches the expected final state" if ok else "ledger does NOT match")
    if not ok and args.order == "commit":
        print("(expected if some ledger files haven't arrived yet: check manifest.csv)")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
