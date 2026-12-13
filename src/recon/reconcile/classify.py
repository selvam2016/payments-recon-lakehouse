"""Match the gateway, the bank and the ledger and give every transaction one outcome.

A run has an as-of date: the day it runs for. It looks at the business days whose
bank file could still be arriving: as_of - 1 (due today) back to as_of - 1 - grace
(the last day a late file is still allowed). A day keeps being re-checked until its
grace period is over, which is how a late bank file clears yesterday's breaks.
"""

from dataclasses import dataclass
from datetime import date, timedelta
from decimal import Decimal

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

# Bank amounts are INR with 2 decimals. Anything bigger than a paisa is a real
# difference; the smallest injected rounding error is 0.02.
TOLERANCE = Decimal("0.01")


@dataclass(frozen=True)
class Outcome:
    code: str
    label: str
    is_break: bool
    description: str


# Order matters: the first rule that applies wins (see outcome_rule).
OUTCOMES = (
    Outcome("missing_in_gateway", "Missing in gateway", True,
            "Bank or ledger has a payment the gateway never sent"),
    Outcome("duplicate", "Duplicate", True,
            "Gateway sent the same payment more than once"),
    Outcome("missing_in_ledger", "Missing in ledger", True,
            "Settled or authorised, but never booked in the ledger"),
    Outcome("missing_in_settlement", "Missing in settlement", True,
            "No bank line yet; can still clear while the bank file may be late"),
    Outcome("amount_mismatch", "Amount mismatch", True,
            "Bank settled a different INR amount than the ledger booked"),
    Outcome("late_settled", "Late settled", False,
            "Everything agrees, but the bank file came after the next day"),
    Outcome("matched", "Matched", False,
            "Gateway, bank and ledger agree, bank file on time"),
)  # fmt: skip

RESULT_COLUMNS = (
    "txn_id",
    "business_date",
    "merchant_id",
    "outcome",
    "is_final",
    "gateway_amount",
    "gateway_currency",
    "received_count",
    "ledger_amount_inr",
    "ledger_entry_count",
    "settled_amount",
    "amount_diff",
    "settlement_id",
    "settlement_lines",
    "settlement_received_date",
    "days_late",
)


def recon_window(as_of: date, grace_days: int) -> tuple[date, date]:
    """First and last business date a run on as_of re-checks."""
    last = as_of - timedelta(days=1)
    return last - timedelta(days=grace_days), last


def _between(col: str, first: date, last: date) -> Column:
    return F.col(col).between(F.lit(first), F.lit(last))


def outcome_rule(tolerance: Decimal = TOLERANCE) -> Column:
    """The six outcomes (plus missing_in_gateway), first match wins.

    Duplicate comes before the amount and settlement checks: a resent payment is
    a break whatever the bank did. Late settled is only for payments where
    everything else agrees, so a late file never hides a real difference.
    """
    diff = F.col("settled_amount") - F.col("ledger_amount_inr")
    due = F.date_add(F.col("business_date"), 1)  # bank file for D is due on D+1
    return (
        F.when(F.col("received_count").isNull(), "missing_in_gateway")
        .when(F.col("received_count") > 1, "duplicate")
        .when(F.col("ledger_entry_count").isNull(), "missing_in_ledger")
        .when(F.col("settlement_lines").isNull(), "missing_in_settlement")
        .when(F.abs(diff) > F.lit(tolerance), "amount_mismatch")
        .when(F.col("settlement_received_date") > due, "late_settled")
        .otherwise("matched")
    )


def classify(
    txns: DataFrame,
    settlement: DataFrame,
    ledger: DataFrame,
    as_of: date,
    grace_days: int,
    business_tz: str = "Asia/Kolkata",
) -> DataFrame:
    """One row per transaction in the window, with its outcome on as_of.

    Inputs are the silver tables. Only bank lines received by as_of count, so a
    rerun for an old date sees what was known that day. Ledger and gateway are
    taken as they stand now.

    It's a full outer join in effect: the window's keys come from all three
    sources, so a bank or ledger line with no gateway payment still gets a row
    (missing_in_gateway) instead of vanishing the way it would in an inner join.
    """
    first, last = recon_window(as_of, grace_days)

    gw = txns.select(
        "txn_id",
        "business_date",
        F.col("merchant_id").alias("gw_merchant_id"),
        F.col("amount").alias("gateway_amount"),
        F.col("currency").alias("gateway_currency"),
        "received_count",
    )
    bank = (
        settlement.filter(F.col("received_date") <= F.lit(as_of))
        .groupBy("txn_id")
        .agg(
            F.count("*").alias("settlement_lines"),
            F.sum("settled_amount").alias("settled_amount"),
            F.max("received_date").alias("settlement_received_date"),
            F.min("settlement_id").alias("settlement_id"),
            F.min("txn_date").alias("bank_txn_date"),
            F.min("merchant_id").alias("bank_merchant_id"),
        )
    )
    # A double booking not yet deleted leaves two live entries with the same
    # amount. The outcome uses the amount; the count is kept so a data quality
    # check can flag it until the delete arrives.
    # booked_at is an instant; with the session in UTC (serverless default) this
    # gives the Indian calendar day the booking was made on
    booked_on = F.to_date(F.from_utc_timestamp(F.col("booked_at"), business_tz))
    books = (
        ledger.filter(~F.col("is_deleted"))
        .groupBy("txn_id")
        .agg(
            F.count("*").alias("ledger_entry_count"),
            F.min("amount_inr").alias("ledger_amount_inr"),
            F.min(booked_on).alias("ledger_booked_date"),
            F.min("merchant_id").alias("ledger_merchant_id"),
        )
    )

    known = gw.select("txn_id")
    keys = (
        gw.filter(_between("business_date", first, last))
        .select("txn_id", "business_date")
        .unionByName(
            bank.filter(_between("bank_txn_date", first, last))
            .join(known, "txn_id", "left_anti")
            .select("txn_id", F.col("bank_txn_date").alias("business_date"))
        )
        .unionByName(
            books.filter(_between("ledger_booked_date", first, last))
            .join(known, "txn_id", "left_anti")
            .select("txn_id", F.col("ledger_booked_date").alias("business_date"))
        )
        .groupBy("txn_id")
        .agg(F.min("business_date").alias("business_date"))
    )

    joined = (
        keys.join(gw.drop("business_date"), "txn_id", "left")
        .join(bank, "txn_id", "left")
        .join(books, "txn_id", "left")
    )
    settled = F.col("settlement_lines").isNotNull()
    return joined.select(
        "txn_id",
        "business_date",
        F.coalesce("gw_merchant_id", "bank_merchant_id", "ledger_merchant_id").alias("merchant_id"),
        outcome_rule().alias("outcome"),
        # the last run that re-checks this day; after it the outcome can't change
        (F.datediff(F.lit(as_of), F.col("business_date")) >= 1 + grace_days).alias("is_final"),
        "gateway_amount",
        "gateway_currency",
        "received_count",
        "ledger_amount_inr",
        F.coalesce("ledger_entry_count", F.lit(0)).cast("int").alias("ledger_entry_count"),
        F.col("settled_amount").cast("decimal(12,2)").alias("settled_amount"),
        (F.col("settled_amount") - F.col("ledger_amount_inr"))
        .cast("decimal(13,2)")
        .alias("amount_diff"),
        "settlement_id",
        F.coalesce("settlement_lines", F.lit(0)).cast("int").alias("settlement_lines"),
        "settlement_received_date",
        F.when(
            settled,
            F.datediff("settlement_received_date", F.date_add(F.col("business_date"), 1)),
        ).alias("days_late"),
    )
