"""Check definitions from conf/dq.yml, and the logic that finds failing rows.

Each check type is a small function from a DataFrame to the rows that fail it,
so the logic is tested on plain DataFrames; only the runner touches tables.
"""

import re
from dataclasses import dataclass
from pathlib import Path

import yaml
from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

SEVERITIES = ("critical", "warning")

# fields each type needs besides name, type and severity
REQUIRED = {
    "not_null": ("table", "columns"),
    "unique": ("table", "columns"),
    "accepted_values": ("table", "column"),
    "sql": ("sql",),
    "row_count_change": ("table", "date_column", "max_change"),
}


@dataclass(frozen=True)
class Check:
    name: str
    type: str
    severity: str
    table: str | None = None  # <layer>.<table>
    columns: tuple[str, ...] = ()
    column: str | None = None
    values: tuple[str, ...] = ()
    values_from: str | None = None  # <layer>.<table>.<column>
    where: str | None = None
    sql: str | None = None
    key: str | None = None  # column shown in the failing-row sample
    date_column: str | None = None
    lookback_days: int = 7
    max_change: float | None = None

    @property
    def sample_column(self) -> str | None:
        return self.key or (self.columns[0] if self.columns else self.column)


def load_checks(path: Path) -> list[Check]:
    """Read and validate dq.yml. A typo fails the task at the start, before any
    check runs, instead of silently skipping a check."""
    raw = yaml.safe_load(Path(path).read_text(encoding="utf-8"))["checks"]
    checks, seen = [], set()
    for item in raw:
        name = item.get("name")
        if not name or name in seen:
            raise ValueError(f"check name missing or repeated: {name!r}")
        seen.add(name)
        kind = item.get("type")
        if kind not in REQUIRED:
            raise ValueError(f"{name}: unknown type {kind!r}, expected one of {sorted(REQUIRED)}")
        if item.get("severity") not in SEVERITIES:
            raise ValueError(f"{name}: severity must be one of {SEVERITIES}")
        missing = [f for f in REQUIRED[kind] if item.get(f) in (None, "", [])]
        if kind == "accepted_values" and not (item.get("values") or item.get("values_from")):
            missing.append("values or values_from")
        if missing:
            raise ValueError(f"{name}: {kind} check needs {missing}")
        unknown = set(item) - set(Check.__dataclass_fields__)
        if unknown:
            raise ValueError(f"{name}: unknown fields {sorted(unknown)}")
        for field in ("columns", "values"):
            if field in item:
                item[field] = tuple(item[field])
        checks.append(Check(**item))
    return checks


PLACEHOLDER = re.compile(r"\{([a-z_]+)(?:\.([a-z_]+))?\}")


def render(text: str, tables: dict[str, str], dates: dict[str, str]) -> str:
    """Fill {layer.table} with full table names and {as_of}-style names with dates.

    tables maps "silver.transactions" to "payflow_dev.silver.transactions". An
    unknown placeholder raises: a misspelt table must not turn into a query that
    quietly returns nothing.
    """

    def sub(m: re.Match) -> str:
        if m.group(2):
            ref = f"{m.group(1)}.{m.group(2)}"
            if ref not in tables:
                raise KeyError(f"unknown table {ref}")
            return tables[ref]
        if m.group(1) not in dates:
            raise KeyError(f"unknown placeholder {{{m.group(1)}}}")
        return dates[m.group(1)]

    return PLACEHOLDER.sub(sub, text)


def any_null(columns: tuple[str, ...]) -> Column:
    cond = F.lit(False)
    for c in columns:
        cond = cond | F.col(c).isNull()
    return cond


def not_null_failures(df: DataFrame, columns: tuple[str, ...]) -> DataFrame:
    return df.filter(any_null(columns))


def unique_failures(df: DataFrame, columns: tuple[str, ...]) -> DataFrame:
    """One row per key that appears more than once (with how often)."""
    return df.groupBy(*columns).count().filter("count > 1")


def accepted_values_failures(df: DataFrame, column: str, allowed: list) -> DataFrame:
    # a null break type is as wrong as an unknown one
    return df.filter(F.col(column).isNull() | ~F.col(column).isin(allowed))


def volume_change(observed: int, history: list[int], max_change: float) -> tuple[bool, str]:
    """Is today's count more than max_change away from the recent average?

    Days with no rows are left out of the average (no data yet, not zero
    payments), and with fewer than 3 days of history there's nothing to compare.
    """
    days = [n for n in history if n > 0]
    if len(days) < 3:
        return False, f"not enough history ({len(days)} days)"
    avg = sum(days) / len(days)
    low, high = avg * (1 - max_change), avg * (1 + max_change)
    return not low <= observed <= high, f"{low:.0f} to {high:.0f} (avg {avg:.0f})"
