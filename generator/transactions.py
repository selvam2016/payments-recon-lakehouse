"""One business day of PayFlow data: gateway events, bank settlement and ledger rows.

Every transaction gets its problem (or none) decided once, up front. The three
sources are then written from that one decision, which is what keeps them
consistent with each other and with the ground truth.
"""

from dataclasses import dataclass, field
from datetime import date, datetime, time, timedelta, timezone
from decimal import ROUND_HALF_UP, Decimal

import numpy as np

from generator.config import PROBLEMS, GeneratorConfig
from generator.merchants import Merchant

IST = timezone(timedelta(hours=5, minutes=30))
CENT = Decimal("0.01")

# rough shape of card traffic through an Indian day (index = hour)
HOUR_WEIGHTS = np.array(
    [1, 0.6, 0.4, 0.3, 0.3, 0.5, 1, 2, 3, 4, 5, 6, 6, 5, 5, 5, 5, 6, 7, 8, 8, 7, 5, 3]
)
HOUR_P = HOUR_WEIGHTS / HOUR_WEIGHTS.sum()
NETWORKS = ("VISA", "MASTERCARD", "RUPAY")
NETWORK_P = (0.45, 0.30, 0.25)
CHANNELS = ("app", "web", "pos")
MALFORMED_KINDS = ("bad_amount", "missing_txn_id", "bad_timestamp")
B36 = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ"


def money(x) -> Decimal:
    """Money is Decimal, rounded half-up to paise. Floats would drift by 0.01."""
    return Decimal(str(x)).quantize(CENT, rounding=ROUND_HALF_UP)


def _base36(n: int, width: int) -> str:
    out = ""
    for _ in range(width):
        n, r = divmod(n, 36)
        out = B36[r] + out
    return out


@dataclass
class Txn:
    txn_id: str
    business_date: date
    merchant_id: str
    event_ts: datetime
    amount: Decimal  # in the card's currency
    currency: str
    fx_rate: Decimal  # INR per unit of currency; 1 for INR
    amount_inr: Decimal
    card_network: str
    card_last4: str
    auth_code: str
    channel: str | None
    problem: str | None = None
    detail: str = ""


@dataclass
class DayData:
    business_date: date
    fx_rate: Decimal
    settlement_late_days: int  # 0 = on time (lands on D+1)
    txns: list[Txn]
    gateway_by_hour: dict[int, list[dict]]
    settlement_rows: list[dict]
    ledger_rows: list[dict]
    malformed: list[dict]  # ground-truth rows for the broken records
    merchant_changes: list = field(default_factory=list)
    merchants_snapshot: list[dict] = field(default_factory=list)

    def expected_outcome(self, t: Txn) -> str:
        if t.problem:
            return t.problem
        return "late_settled" if self.settlement_late_days else "matched"


def gateway_record(t: Txn) -> dict:
    """Gateway sends amounts in minor units (paise, cents) as integers, like most
    payment APIs, so there's no float rounding on the way in."""
    rec = {
        "txn_id": t.txn_id,
        "merchant_id": t.merchant_id,
        "event_ts": t.event_ts.isoformat(),
        "amount_minor": int(t.amount * 100),
        "currency": t.currency,
        "card_network": t.card_network,
        "card_last4": t.card_last4,
        "auth_code": t.auth_code,
        "status": "AUTHORIZED",
    }
    if t.channel is not None:
        rec["channel"] = t.channel
    return rec


def _mismatched_amount(t: Txn, u_kind: float, u_size: float) -> tuple[Decimal, Decimal, str]:
    """Settled INR amount, FX rate the bank used, and a note on what went wrong."""
    if t.currency != "INR" and u_kind < 0.5:
        bad_rate = (t.fx_rate * Decimal(str(1 - (0.005 + 0.015 * u_size)))).quantize(
            Decimal("0.0001"), rounding=ROUND_HALF_UP
        )
        return money(t.amount * bad_rate), bad_rate, f"bank used fx {bad_rate} not {t.fx_rate}"
    if u_kind < 0.6:
        diff = money(0.02 + 0.97 * u_size)
        sign = -1 if u_kind < 0.4 else 1
        return t.amount_inr + sign * diff, t.fx_rate, f"rounding difference of {sign * diff}"
    pct = 1 + 9 * u_size
    settled = money(t.amount_inr * Decimal(str(1 - pct / 100)))
    return settled, t.fx_rate, f"short settled by {pct:.1f}%"


def generate_day(
    cfg: GeneratorConfig,
    day: date,
    day_number: int,
    merchants: list[Merchant],
    weights: np.ndarray,
    fx_rate: Decimal,
    rng: np.random.Generator,
) -> DayData:
    """Draw every random number for the day in one fixed order, then build rows.

    Fixed order is what makes the output repeatable: the same seed hands out the
    same numbers in the same sequence.
    """
    ymd = day.strftime("%Y%m%d")
    late = rng.random() < cfg.late_file_rate
    late_days = int(rng.integers(cfg.late_min_days, cfg.late_max_days + 1)) if late else 0

    weekend = day.weekday() >= 5
    n = int(rng.poisson(cfg.txns_per_day * (0.6 if weekend else 1.0)))
    hours = rng.choice(24, size=n, p=HOUR_P)
    seconds = rng.integers(0, 3600, size=n)
    merchant_idx = rng.choice(len(merchants), size=n, p=weights)
    foreign = rng.random(n) < cfg.foreign_currency_share
    inr_amounts = np.clip(rng.lognormal(np.log(800), 1.0, n), 10, 200_000)
    usd_amounts = np.clip(rng.lognormal(np.log(40), 0.8, n), 1, 5_000)
    networks = rng.choice(len(NETWORKS), size=n, p=NETWORK_P)
    last4 = rng.integers(0, 10_000, size=n)
    auth = rng.integers(0, 36**6, size=n)
    channels = rng.integers(0, len(CHANNELS), size=n)
    u_problem = rng.random(n)
    u_kind = rng.random(n)
    u_size = rng.random(n)
    book_delay = rng.integers(30, 1800, size=n)  # ledger books 30 s to 30 min later
    bank_refs = rng.integers(10**11, 10**12, size=n)

    edges = np.cumsum([cfg.problem_rates[p] for p in PROBLEMS])
    with_channel = day_number >= cfg.schema_change_day
    midnight = datetime.combine(day, time(0), tzinfo=IST)
    settle_date = day + timedelta(days=1)

    txns: list[Txn] = []
    gateway_by_hour: dict[int, list[dict]] = {h: [] for h in range(24)}
    settlement_rows: list[dict] = []
    ledger_rows: list[dict] = []

    # time order, so txn ids rise through the day like a real sequence
    for k, j in enumerate(np.lexsort((seconds, hours)), start=1):
        hour = int(hours[j])
        is_usd = bool(foreign[j])
        amount = money(usd_amounts[j] if is_usd else inr_amounts[j])
        rate = fx_rate if is_usd else Decimal("1")
        hit = int(np.searchsorted(edges, u_problem[j], side="right"))
        t = Txn(
            txn_id=f"TXN-{ymd}-{k:06d}",
            business_date=day,
            merchant_id=merchants[merchant_idx[j]].merchant_id,
            event_ts=midnight + timedelta(hours=hour, seconds=int(seconds[j])),
            amount=amount,
            currency="USD" if is_usd else "INR",
            fx_rate=rate,
            amount_inr=money(amount * rate),
            card_network=NETWORKS[networks[j]],
            card_last4=f"{last4[j]:04d}",
            auth_code=_base36(int(auth[j]), 6),
            channel=CHANNELS[channels[j]] if with_channel else None,
            problem=PROBLEMS[hit] if hit < len(PROBLEMS) else None,
        )
        txns.append(t)

        record = gateway_record(t)
        gateway_by_hour[hour].append(record)
        if t.problem == "duplicate":
            # the resend lands in the next hourly file (same file for the 23:00 hour)
            resend_hour = min(hour + 1, 23)
            gateway_by_hour[resend_hour].append(dict(record))
            t.detail = f"resent in hour {resend_hour:02d} file"

        if t.problem != "missing_in_settlement":
            settled, bank_rate = t.amount_inr, t.fx_rate
            if t.problem == "amount_mismatch":
                settled, bank_rate, t.detail = _mismatched_amount(t, u_kind[j], u_size[j])
            settlement_rows.append(
                {
                    "settlement_id": f"STL-{ymd}-{len(settlement_rows) + 1:06d}",
                    "txn_id": t.txn_id,
                    "merchant_id": t.merchant_id,
                    "txn_date": day.isoformat(),
                    "settlement_date": settle_date.isoformat(),
                    "settled_amount": f"{settled:.2f}",
                    "settlement_currency": "INR",
                    "original_amount": f"{t.amount:.2f}",
                    "original_currency": t.currency,
                    "fx_rate": f"{bank_rate:.4f}",
                    "bank_ref": str(bank_refs[j]),
                }
            )

        if t.problem != "missing_in_ledger":
            booked_at = t.event_ts + timedelta(seconds=int(book_delay[j]))
            ledger_rows.append(
                {
                    "entry_id": f"LE-{ymd}-{len(ledger_rows) + 1:06d}",
                    "txn_id": t.txn_id,
                    "merchant_id": t.merchant_id,
                    "amount_inr": t.amount_inr,
                    "original_amount": t.amount,
                    "original_currency": t.currency,
                    "status": "BOOKED",
                    "booked_at": booked_at,
                    "updated_at": booked_at,
                }
            )

    if late_days:
        for t in txns:
            if t.problem is None:
                t.detail = f"bank file landed {late_days} day(s) late"

    malformed = _add_malformed(cfg, day, ymd, n, merchants, weights, rng, gateway_by_hour)
    return DayData(
        business_date=day,
        fx_rate=fx_rate,
        settlement_late_days=late_days,
        txns=txns,
        gateway_by_hour=gateway_by_hour,
        settlement_rows=settlement_rows,
        ledger_rows=ledger_rows,
        malformed=malformed,
    )


def _add_malformed(cfg, day, ymd, n, merchants, weights, rng, gateway_by_hour) -> list[dict]:
    """Broken records mixed into the hourly files. They are extra junk, not real
    transactions, so the six recon outcomes stay clean; bronze must quarantine them."""
    truth = []
    for i in range(1, int(rng.binomial(n, cfg.malformed_rate)) + 1):
        kind = MALFORMED_KINDS[rng.integers(len(MALFORMED_KINDS))]
        hour = int(rng.choice(24, p=HOUR_P))
        merchant_id = merchants[rng.choice(len(merchants), p=weights)].merchant_id
        amount_minor = int(rng.integers(1_000, 500_000))
        txn_id = f"BAD-{ymd}-{i:04d}"
        ts = datetime.combine(day, time(hour, int(rng.integers(0, 60))), tzinfo=IST)
        rec = {
            "txn_id": txn_id,
            "merchant_id": merchant_id,
            "event_ts": ts.isoformat(),
            "amount_minor": amount_minor,
            "currency": "INR",
            "card_network": "VISA",
            "card_last4": "0000",
            "auth_code": "XXXXXX",
            "status": "AUTHORIZED",
        }
        if kind == "bad_amount":
            rec["amount_minor"] = f"{amount_minor}"[:-1] + "O"  # letter O, not zero
        elif kind == "missing_txn_id":
            del rec["txn_id"]
            txn_id = ""
        else:
            rec["event_ts"] = f"{day.isoformat()} 25:61:00"
        rows = gateway_by_hour[hour]
        rows.insert(int(rng.integers(0, len(rows) + 1)), rec)
        truth.append(
            {
                "txn_id": txn_id,
                "business_date": day.isoformat(),
                "merchant_id": merchant_id,
                "expected_outcome": "quarantined",
                "injected_problem": "malformed_row",
                "detail": f"{kind} in gateway_{day.isoformat()}_{hour:02d}.json",
            }
        )
    return truth
