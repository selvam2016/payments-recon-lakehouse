"""What each landing source looks like to bronze: folder, format, column types
to pin, and which columns must be present for a row to be usable.

This is the consumer side of the file contract. tests/unit/test_bronze.py checks
it against the generator's columns, so the two sides can't drift apart.
"""

from dataclasses import dataclass, field


@dataclass(frozen=True)
class SourceSpec:
    name: str  # also the landing folder and the bronze table suffix
    file_format: str  # cloudFiles.format
    grain: str  # written into the table comment
    # Types Auto Loader must not guess. Inference would read card_last4 "0042"
    # as the number 42 and drop the leading zeros; IDs and money get pinned here.
    schema_hints: str
    required: tuple[str, ...]  # null in any of these -> quarantine
    # columns that must parse as a timestamp; bronze keeps them as text, exactly
    # as received, and flags the ones that don't parse
    timestamps: tuple[str, ...] = ()
    allowed: dict[str, tuple[str, ...]] = field(default_factory=dict)  # column -> valid values
    reader_options: dict[str, str] = field(default_factory=dict)

    @property
    def table(self) -> str:
        return f"{self.name}_raw"


SOURCES: dict[str, SourceSpec] = {
    "gateway": SourceSpec(
        name="gateway",
        file_format="json",
        grain="one row per gateway record as received (duplicates and broken records included)",
        schema_hints=(
            "txn_id STRING, merchant_id STRING, event_ts STRING, amount_minor BIGINT, "
            "currency STRING, card_network STRING, card_last4 STRING, auth_code STRING, "
            "status STRING"
        ),
        required=("txn_id", "merchant_id", "amount_minor", "event_ts"),
        timestamps=("event_ts",),
    ),
    "settlement": SourceSpec(
        name="settlement",
        file_format="csv",
        grain="one row per line of a bank settlement file",
        schema_hints=(
            "settlement_id STRING, txn_id STRING, merchant_id STRING, txn_date DATE, "
            "settlement_date DATE, settled_amount DECIMAL(12,2), settlement_currency STRING, "
            "original_amount DECIMAL(12,2), original_currency STRING, fx_rate DECIMAL(12,4), "
            "bank_ref STRING"
        ),
        required=("settlement_id", "txn_id", "settled_amount"),
        reader_options={"header": "true"},
    ),
    "merchants": SourceSpec(
        name="merchants",
        file_format="csv",
        grain="one row per merchant per daily snapshot file",
        schema_hints=(
            "merchant_id STRING, merchant_name STRING, mcc STRING, city STRING, "
            "bank_account STRING, ifsc STRING, updated_at DATE"
        ),
        required=("merchant_id",),
        reader_options={"header": "true"},
    ),
    "ledger": SourceSpec(
        name="ledger",
        file_format="parquet",
        grain="one row per ledger change (full load and daily change files, Op I/U/D)",
        # Parquet carries its own types; nothing to pin
        schema_hints="",
        required=("Op", "commit_ts", "entry_id", "txn_id"),
        allowed={"Op": ("I", "U", "D")},
    ),
}
