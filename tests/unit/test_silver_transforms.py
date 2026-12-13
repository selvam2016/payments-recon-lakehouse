"""The DataFrame logic behind each silver MERGE: typing, dedup, last change per
entry, snapshot hashing. No tables involved, so these run anywhere."""

from datetime import datetime
from decimal import Decimal

from recon.transforms.gateway import clean_gateway, one_row_per_txn
from recon.transforms.ledger import last_change_per_entry
from recon.transforms.merchants import merchant_snapshots
from recon.transforms.settlement import latest_settlement_lines

GATEWAY = (
    "txn_id STRING, merchant_id STRING, event_ts STRING, amount_minor BIGINT, "
    "currency STRING, card_network STRING, card_last4 STRING, auth_code STRING, "
    "status STRING, _source_file STRING, _ingested_at TIMESTAMP, _quarantine_reason STRING"
)
T0 = datetime(2026, 12, 2, 1, 0)
T1 = datetime(2026, 12, 3, 1, 0)


def gw(txn_id, file, ingested=T0, amount=93812, reason=None, ts="2026-12-01T23:50:00+05:30"):
    return (txn_id, "M0079", ts, amount, " inr", "visa", "0042", "AB12CD", "AUTHORIZED",
            file, ingested, reason)  # fmt: skip


def test_gateway_types_amount_date_and_drops_quarantined(spark):
    df = spark.createDataFrame(
        [gw("TXN-1", "f_23.json"), gw(None, "f_23.json", reason="missing_txn_id")], GATEWAY
    )
    out = clean_gateway(df)
    rows = out.collect()
    assert len(rows) == 1
    r = rows[0]
    assert r.amount == Decimal("938.12")
    assert (r.currency, r.card_network, r.card_last4) == ("INR", "VISA", "0042")
    # 23:50 IST is 18:20 UTC the same day; the business date is the local one
    assert str(r.business_date) == "2026-12-01"
    # read back as text in the session time zone (UTC); collect() would shift
    # it to the laptop's local time
    assert out.selectExpr("CAST(event_ts AS STRING)").first()[0] == "2026-12-01 18:20:00"
    assert r.channel is None  # files from before the gateway added the column


def test_gateway_keeps_channel_once_it_exists(spark):
    df = spark.createDataFrame([gw("TXN-1", "f.json")], GATEWAY).selectExpr("*", "'APP' AS channel")
    assert clean_gateway(df).first().channel == "APP"


def test_resent_copies_collapse_to_the_first_received(spark):
    df = spark.createDataFrame(
        [
            gw("TXN-42", "gateway_2026-12-01_04.json"),
            gw("TXN-42", "gateway_2026-12-01_03.json"),
            gw("TXN-43", "gateway_2026-12-01_03.json"),
        ],
        GATEWAY,
    )
    rows = {r.txn_id: r for r in one_row_per_txn(clean_gateway(df)).collect()}
    assert rows["TXN-42"].received_count == 2
    assert rows["TXN-42"]._source_file.endswith("_03.json")
    assert rows["TXN-43"].received_count == 1


LEDGER = (
    "Op STRING, commit_ts TIMESTAMP, entry_id STRING, txn_id STRING, merchant_id STRING, "
    "amount_inr DECIMAL(12,2), original_amount DECIMAL(12,2), original_currency STRING, "
    "status STRING, booked_at TIMESTAMP, updated_at TIMESTAMP, _source_file STRING, "
    "_ingested_at TIMESTAMP, _quarantine_reason STRING"
)


def le(op, minute, amount, status="BOOKED", entry="LE-257", file="changes_02.parquet"):
    ts = datetime(2026, 12, 2, 4, minute)
    return (op, ts, entry, "TXN-259", "M0001", Decimal(amount), Decimal(amount), "INR",
            status, ts, ts, file, T0, None)  # fmt: skip


def test_last_change_wins_within_a_batch(spark):
    # booked wrong, corrected, posted: listed out of order to show commit_ts decides
    df = spark.createDataFrame(
        [
            le("U", 46, "2283.04"),
            le("I", 9, "3259.50"),
            le("U", 55, "2283.04", status="POSTED"),
        ],
        LEDGER,
    )
    rows = last_change_per_entry(df).collect()
    assert len(rows) == 1
    assert (rows[0].amount_inr, rows[0].status) == (Decimal("2283.04"), "POSTED")
    assert rows[0].is_deleted is False


def test_delete_becomes_a_tombstone(spark):
    df = spark.createDataFrame([le("I", 9, "100.00"), le("D", 30, "100.00")], LEDGER)
    row = last_change_per_entry(df).first()
    assert row.is_deleted is True
    assert row.commit_ts == datetime(2026, 12, 2, 4, 30)


def test_same_commit_ts_later_operation_wins(spark):
    df = spark.createDataFrame([le("D", 9, "100.00"), le("I", 9, "100.00")], LEDGER)
    assert last_change_per_entry(df).first().is_deleted is True


MERCHANTS = (
    "merchant_id STRING, merchant_name STRING, mcc STRING, city STRING, bank_account STRING, "
    "ifsc STRING, updated_at DATE, _source_file STRING, _ingested_at TIMESTAMP, "
    "_quarantine_reason STRING"
)


def mer(account, day, name="Dar-Shanker", ingested=T0, city="Pune"):
    file = f"/Volumes/payflow_dev/landing/files/merchants/merchants_2026-12-{day:02d}.csv"
    return ("M0118", name, "5411", city, account, "HDFC0001", None, file, ingested, None)


def test_snapshot_date_comes_from_the_file_name(spark):
    df = spark.createDataFrame([mer("655340659540", 3), mer("994643928442", 4)], MERCHANTS)
    rows = sorted(merchant_snapshots(df).collect(), key=lambda r: r.snapshot_date)
    assert [str(r.snapshot_date) for r in rows] == ["2026-12-03", "2026-12-04"]
    assert rows[0].row_hash != rows[1].row_hash  # bank account changed


def test_hash_ignores_untracked_columns_and_whitespace(spark):
    a = mer("655340659540", 3)
    b = mer(" 655340659540 ", 4)
    b = b[:6] + (datetime(2026, 12, 4).date(),) + b[7:]  # only updated_at differs
    rows = merchant_snapshots(spark.createDataFrame([a, b], MERCHANTS)).collect()
    assert rows[0].row_hash == rows[1].row_hash


def test_hash_tells_null_from_empty(spark):
    df = spark.createDataFrame([mer("1", 3, city=None), mer("1", 4, city="")], MERCHANTS)
    rows = merchant_snapshots(df).collect()
    assert rows[0].row_hash != rows[1].row_hash


def test_reloaded_snapshot_keeps_the_latest_load(spark):
    df = spark.createDataFrame(
        [mer("655340659540", 3), mer("999999999999", 3, ingested=T1)], MERCHANTS
    )
    rows = merchant_snapshots(df).collect()
    assert [r.bank_account for r in rows] == ["999999999999"]


SETTLEMENT = (
    "settlement_id STRING, txn_id STRING, merchant_id STRING, txn_date DATE, "
    "settlement_date DATE, settled_amount DECIMAL(12,2), settlement_currency STRING, "
    "original_amount DECIMAL(12,2), original_currency STRING, fx_rate DECIMAL(12,4), "
    "bank_ref STRING, _source_file STRING, _ingested_at TIMESTAMP, _quarantine_reason STRING"
)


def test_settlement_line_loaded_last_wins(spark):
    def line(amount, ingested):
        amounts = (Decimal(amount), "inr", Decimal("2759.46"), "INR", Decimal("1.0000"))
        return ("STL-546", "TXN-547", "M0001", T0.date(), T1.date(), *amounts, "R1", "s.csv",
                ingested, None)  # fmt: skip

    df = spark.createDataFrame([line("2758.93", T1), line("2759.46", T0)], SETTLEMENT)
    rows = latest_settlement_lines(df).collect()
    assert len(rows) == 1
    assert rows[0].settled_amount == Decimal("2758.93")
    assert rows[0].settlement_currency == "INR"


def test_settlement_received_date_comes_from_the_landing_folder(spark):
    file = "/Volumes/x/landing/files/settlement/received=2026-12-13/settlement_2026-12-09.csv"
    amounts = (Decimal("498.21"), "INR", Decimal("498.21"), "INR", Decimal("1.0000"))
    row = ("STL-1", "TXN-1", "M0007", T0.date(), T1.date(), *amounts, "R1", file, T1, None)
    out = latest_settlement_lines(spark.createDataFrame([row], SETTLEMENT)).first()
    assert str(out.received_date) == "2026-12-13"
