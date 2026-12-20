"""The gold views finance reads: recon_published, recon_breaks and recon_status.

They sit next to the DQ code because all three depend on ops.dq_result: what
finance sees is decided by which runs passed. The rules (rupee value, age, open
or final) are here rather than in the dashboard's charts, so they're tested and
every chart uses the same definition.

Each view has a *_select function that takes table names, so the logic runs in
tests on plain temp views.
"""

from recon.reconcile.gold import DDL_COLUMNS
from recon.utils.config import table_name

ARRIVAL_CHECK = "bank_file_arrived"  # name of the check in conf/dq.yml

PUBLISHED_GRAIN = (
    "Grain: one row per transaction, latest outcome up to the last as-of date that passed DQ"
)
BREAKS_GRAIN = "Grain: one row per transaction that is a break in recon_published"
STATUS_GRAIN = "Grain: one row per as-of date that was checked, from its most recent DQ run"


def _latest_runs(dq_result: str) -> str:
    """CTEs: the most recent DQ run of each as-of date, as `latest` (rn = 1)."""
    return f"""runs AS (
            SELECT as_of_date, run_id, max(checked_at) AS checked_at,
                   sum(CASE WHEN severity = 'critical' AND status <> 'passed' THEN 1 ELSE 0 END)
                       AS critical_failures,
                   sum(CASE WHEN severity = 'warning' AND status <> 'passed' THEN 1 ELSE 0 END)
                       AS warnings,
                   max(CASE WHEN check_name = '{ARRIVAL_CHECK}' THEN status END) AS arrival
            FROM {dq_result}
            GROUP BY as_of_date, run_id
        ), latest AS (
            SELECT *, row_number() OVER (PARTITION BY as_of_date ORDER BY checked_at DESC) AS rn
            FROM runs
        )"""


def published_view_sql(cfg: dict) -> str:
    """gold.recon_published: results only up to the last as-of date whose checks passed.

    A recon run writes its results before dq_check looks at them, so on a red day
    recon_latest already holds numbers nobody has vouched for. This view stops at
    published_through: the latest as-of date whose most recent DQ run had no
    critical failure. A passing run vouches for everything up to its date (the
    uniqueness check covers the whole table), so a later failed day keeps the
    dashboard on the last good one until it's fixed and rerun.
    """
    cols = ", ".join(DDL_COLUMNS["fact_recon_result"])
    return f"""
        CREATE OR REPLACE VIEW {table_name(cfg, "gold", "recon_published")}
        COMMENT '{PUBLISHED_GRAIN}'
        AS WITH {_latest_runs(table_name(cfg, "ops", "dq_result"))}, cutoff AS (
            SELECT max(as_of_date) AS published_through
            FROM latest WHERE rn = 1 AND critical_failures = 0
        )
        SELECT {cols}, published_through FROM (
            SELECT f.*, c.published_through,
                   row_number() OVER (PARTITION BY f.txn_id ORDER BY f.as_of_date DESC) AS rn
            FROM {table_name(cfg, "gold", "fact_recon_result")} f
            JOIN cutoff c ON f.as_of_date <= c.published_through
        ) WHERE rn = 1"""


def breaks_select(published: str, break_types: str, merchants: str) -> str:
    """Every break with the rupees in question and its age.

    value_inr by type:
    - amount mismatch: only the difference, the rest of the payment is fine
    - duplicate: one payment amount per extra copy, what would be paid twice
    - missing somewhere: the whole payment

    The ledger amount comes first because it's always INR. A payment missing from
    the ledger uses the bank amount, then the gateway amount if that was in INR.
    A foreign payment with neither stays NULL: there's no rate to convert it with,
    and NULL is better than a dollar amount added up as rupees.

    Late settled isn't a break, so it's not here: the money arrived.
    """
    amount = """coalesce(p.ledger_amount_inr, p.settled_amount,
                     CASE WHEN p.gateway_currency = 'INR' THEN p.gateway_amount END)"""
    return f"""
        SELECT p.txn_id, p.business_date, p.merchant_id, m.merchant_name,
               p.break_type, b.label AS break_label,
               CAST(CASE p.break_type
                   WHEN 'amount_mismatch' THEN abs(p.amount_diff)
                   WHEN 'duplicate' THEN {amount} * (p.received_count - 1)
                   ELSE {amount}
               END AS DECIMAL(14,2)) AS value_inr,
               p.is_final,
               datediff(p.published_through, p.business_date) AS age_days,
               p.published_through
        FROM {published} p
        JOIN {break_types} b ON b.break_type = p.break_type AND b.is_break
        LEFT JOIN {merchants} m ON m.merchant_sk = p.merchant_sk"""


def breaks_view_sql(cfg: dict) -> str:
    gold = {t: table_name(cfg, "gold", t) for t in
            ("recon_breaks", "recon_published", "dim_break_type", "dim_merchant")}  # fmt: skip
    select = breaks_select(gold["recon_published"], gold["dim_break_type"], gold["dim_merchant"])
    return f"CREATE OR REPLACE VIEW {gold['recon_breaks']} COMMENT '{BREAKS_GRAIN}' AS {select}"


def status_select(dq_result: str) -> str:
    """Per as-of date: did the checks pass, and had the bank file come?

    Finance can't read ops, so without this a red day would only look like a
    dashboard that stopped moving. Dates checked before the arrival check existed
    say 'not checked' rather than pretending the file was there.
    """
    return f"""
        WITH {_latest_runs(dq_result)}
        SELECT as_of_date,
               CASE WHEN critical_failures = 0 THEN 'passed' ELSE 'failed' END AS checks_status,
               critical_failures, warnings,
               CASE arrival WHEN 'passed' THEN 'arrived' WHEN 'failed' THEN 'not arrived'
                            ELSE 'not checked' END AS bank_file,
               max(CASE WHEN critical_failures = 0 THEN as_of_date END) OVER ()
                   AS published_through,
               as_of_date = max(as_of_date) OVER () AS is_latest,
               checked_at
        FROM latest WHERE rn = 1"""


def status_view_sql(cfg: dict) -> str:
    select = status_select(table_name(cfg, "ops", "dq_result"))
    view = table_name(cfg, "gold", "recon_status")
    return f"CREATE OR REPLACE VIEW {view} COMMENT '{STATUS_GRAIN}' AS {select}"


def serving_views_sql(cfg: dict) -> list[str]:
    """In creation order: recon_breaks reads recon_published."""
    return [published_view_sql(cfg), breaks_view_sql(cfg), status_view_sql(cfg)]
