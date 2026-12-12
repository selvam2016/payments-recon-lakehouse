"""Write files in the layout the landing volume uses.

Every writer uses "\\n" line endings and fixed column order, so the same data
gives byte-identical files on Windows and on the Linux CI runner.
"""

import csv
import json
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

LEDGER_SCHEMA = pa.schema(
    [
        # DMS-style columns: Op (I/U/D) and the commit timestamp. The full load
        # carries them too (Op = I), so silver applies the full load and the
        # later change files with the same code.
        ("Op", pa.string()),
        ("commit_ts", pa.timestamp("us", tz="UTC")),
        ("entry_id", pa.string()),
        ("txn_id", pa.string()),
        ("merchant_id", pa.string()),
        ("amount_inr", pa.decimal128(12, 2)),
        ("original_amount", pa.decimal128(12, 2)),
        ("original_currency", pa.string()),
        ("status", pa.string()),
        ("booked_at", pa.timestamp("us", tz="UTC")),
        ("updated_at", pa.timestamp("us", tz="UTC")),
    ]
)


def write_json_lines(path: Path, records: list[dict]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="\n") as f:
        for rec in records:
            f.write(json.dumps(rec, ensure_ascii=False, separators=(",", ":")) + "\n")


def write_csv(path: Path, rows: list[dict], columns: list[str]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=columns, lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)


def write_ledger_parquet(path: Path, rows: list[dict]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    table = pa.Table.from_pylist(rows, schema=LEDGER_SCHEMA)
    pq.write_table(table, path, compression="snappy")


# the ledger as a table, without the change columns: what silver should end up with
LEDGER_FINAL_SCHEMA = pa.schema([f for f in LEDGER_SCHEMA if f.name not in ("Op", "commit_ts")])


def write_ledger_final(path: Path, rows: list[dict]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    table = pa.Table.from_pylist(rows, schema=LEDGER_FINAL_SCHEMA)
    pq.write_table(table, path, compression="snappy")
