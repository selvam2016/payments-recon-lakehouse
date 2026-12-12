"""Load and check generator/config.yml."""

from dataclasses import dataclass
from datetime import date
from pathlib import Path

import yaml

# Order matters: one random number per transaction is compared against these
# rates in this order, so changing the order changes which transactions get hit.
PROBLEMS = ("duplicate", "amount_mismatch", "missing_in_settlement", "missing_in_ledger")

DEFAULT_CONFIG = Path(__file__).parent / "config.yml"


@dataclass(frozen=True)
class GeneratorConfig:
    seed: int
    start_date: date
    days: int
    txns_per_day: int
    merchants: int
    foreign_currency_share: float
    usd_inr_start: float
    problem_rates: dict[str, float]
    malformed_rate: float
    late_file_rate: float
    late_min_days: int
    late_max_days: int
    merchant_changes_per_week: float
    schema_change_day: int
    ledger_status_updates: float
    ledger_amount_corrections: float
    ledger_double_bookings: float


def load_generator_config(path: Path = DEFAULT_CONFIG) -> GeneratorConfig:
    """Fail early on a bad config instead of writing a month of wrong data."""
    raw = yaml.safe_load(Path(path).read_text(encoding="utf-8"))
    late = raw["late_settlement"]
    ledger = raw["ledger_changes"]
    cfg = GeneratorConfig(
        seed=int(raw["seed"]),
        start_date=raw["start_date"],
        days=int(raw["days"]),
        txns_per_day=int(raw["txns_per_day"]),
        merchants=int(raw["merchants"]),
        foreign_currency_share=float(raw["foreign_currency_share"]),
        usd_inr_start=float(raw["usd_inr_start"]),
        problem_rates={k: float(v) for k, v in raw["problem_rates"].items()},
        malformed_rate=float(raw["malformed_rate"]),
        late_file_rate=float(late["file_rate"]),
        late_min_days=int(late["min_days"]),
        late_max_days=int(late["max_days"]),
        merchant_changes_per_week=float(raw["merchant_changes_per_week"]),
        schema_change_day=int(raw["schema_change_day"]),
        ledger_status_updates=float(ledger["status_updates"]),
        ledger_amount_corrections=float(ledger["amount_corrections"]),
        ledger_double_bookings=float(ledger["double_bookings"]),
    )
    validate(cfg)
    return cfg


def validate(cfg: GeneratorConfig) -> None:
    if not isinstance(cfg.start_date, date):
        raise ValueError("start_date must be a date like 2026-12-01")
    if set(cfg.problem_rates) != set(PROBLEMS):
        raise ValueError(f"problem_rates needs exactly these keys: {', '.join(PROBLEMS)}")
    rates = [*cfg.problem_rates.values(), cfg.malformed_rate, cfg.late_file_rate]
    if any(not 0 <= r < 1 for r in rates):
        raise ValueError("every rate must be between 0 and 1")
    # problems are meant to be the exception; a typo like 0.5 would drown the matches
    if sum(cfg.problem_rates.values()) > 0.2:
        raise ValueError("problem_rates add up to more than 20%")
    if cfg.days < 1 or cfg.txns_per_day < 1 or cfg.merchants < 1:
        raise ValueError("days, txns_per_day and merchants must be at least 1")
    if not 1 <= cfg.late_min_days <= cfg.late_max_days:
        raise ValueError("late_settlement needs 1 <= min_days <= max_days")
    ledger = (cfg.ledger_status_updates, cfg.ledger_amount_corrections, cfg.ledger_double_bookings)
    if any(n < 0 for n in ledger):
        raise ValueError("ledger_changes counts can't be negative")
