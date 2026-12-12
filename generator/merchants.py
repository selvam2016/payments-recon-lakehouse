"""Merchant master data and its slow changes (the source for SCD2 in silver)."""

from dataclasses import asdict, dataclass
from datetime import date

import numpy as np
from faker import Faker

# grocery, restaurants, electronics, misc retail, taxi, pharmacy, cinema, clothing
MCCS = ("5411", "5812", "5732", "5999", "4121", "5912", "7832", "5691")
BANK_CODES = ("HDFC", "ICIC", "SBIN", "UTIB", "KKBK", "PUNB")
CHANGEABLE = ("merchant_name", "mcc", "bank_account")


@dataclass
class Merchant:
    merchant_id: str
    merchant_name: str
    mcc: str
    city: str
    bank_account: str
    ifsc: str
    updated_at: date


@dataclass(frozen=True)
class MerchantChange:
    merchant_id: str
    change_date: date
    attribute: str
    old_value: str
    new_value: str


def _bank_account(rng: np.random.Generator) -> str:
    return "".join(str(d) for d in rng.integers(0, 10, size=12))


def initial_merchants(n: int, fake: Faker, rng: np.random.Generator, start: date) -> list[Merchant]:
    merchants = []
    for i in range(1, n + 1):
        bank = BANK_CODES[rng.integers(len(BANK_CODES))]
        merchants.append(
            Merchant(
                merchant_id=f"M{i:04d}",
                merchant_name=fake.company(),
                mcc=MCCS[rng.integers(len(MCCS))],
                city=fake.city(),
                bank_account=_bank_account(rng),
                ifsc=f"{bank}0{rng.integers(0, 1_000_000):06d}",
                updated_at=start,
            )
        )
    return merchants


def merchant_weights(n: int) -> np.ndarray:
    """A few big merchants and a long tail, like real card traffic."""
    w = 1.0 / np.arange(1, n + 1) ** 0.8
    return w / w.sum()


def apply_daily_changes(
    merchants: list[Merchant],
    fake: Faker,
    rng: np.random.Generator,
    day: date,
    per_week: float,
) -> list[MerchantChange]:
    """Change a few merchants in place and return what changed.

    Distinct merchants per day: two changes to one merchant on one day would
    show up as a single change in the daily snapshot, and the ground truth
    would no longer match what silver can see.
    """
    count = min(int(rng.poisson(per_week / 7)), len(merchants))
    picked = rng.choice(len(merchants), size=count, replace=False)
    changes = []
    for idx in sorted(picked):
        m = merchants[idx]
        attribute = CHANGEABLE[rng.integers(len(CHANGEABLE))]
        old = getattr(m, attribute)
        if attribute == "merchant_name":
            new = fake.company()
        elif attribute == "mcc":
            others = [c for c in MCCS if c != old]
            new = others[rng.integers(len(others))]
        else:
            new = _bank_account(rng)
        if new == old:
            continue
        setattr(m, attribute, new)
        m.updated_at = day
        changes.append(MerchantChange(m.merchant_id, day, attribute, old, new))
    return changes


def snapshot(merchants: list[Merchant]) -> list[dict]:
    """Copy of the merchant list as it stands at the end of a day."""
    return [asdict(m) for m in merchants]
