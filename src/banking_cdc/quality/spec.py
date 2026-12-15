"""What a valid record is, per table. Mirrors the CHECK and NOT NULL rules of the source DDL
(``sql/source/020_tables.sql``); a unit test keeps the two in step.

Only columns that Bronze leaves in clear can be range-checked. Masked columns (email, phone,
date of birth, free text) are pseudonyms, so for them only presence can be validated.
"""

from __future__ import annotations

from collections.abc import Mapping

MIN_DATE = "2000-01-01"

# Active ISO 4217 alphabetic codes (funds and precious-metal codes left out).
ISO_4217 = frozenset(
    """AED AFN ALL AMD ANG AOA ARS AUD AWG AZN BAM BBD BDT BGN BHD BIF BMD BND BOB BRL BSD BTN BWP
    BYN BZD CAD CDF CHF CLP CNY COP CRC CUP CVE CZK DJF DKK DOP DZD EGP ERN ETB EUR FJD FKP GBP GEL
    GHS GIP GMD GNF GTQ GYD HKD HNL HTG HUF IDR ILS INR IQD IRR ISK JMD JOD JPY KES KGS KHR KMF KPW
    KRW KWD KYD KZT LAK LBP LKR LRD LSL LYD MAD MDL MGA MKD MMK MNT MOP MRU MUR MVR MWK MXN MYR MZN
    NAD NGN NIO NOK NPR NZD OMR PAB PEN PGK PHP PKR PLN PYG QAR RON RSD RUB RWF SAR SBD SCR SDG SEK
    SGD SHP SLE SOS SRD SSP STN SVC SYP SZL THB TJS TMT TND TOP TRY TTD TWD TZS UAH UGX USD UYU UZS
    VES VND VUV WST XAF XCD XCG XOF XPF YER ZAR ZMW ZWG""".split()  # noqa: SIM905 - a list of 150 quoted codes is unreadable
)

# Identifiers and idempotency keys are never trimmed: Clean must hold the source value.
UNTRIMMED = frozenset(
    ["customer_number", "transaction_reference", "transfer_reference", "reversal_reference"]
)

REQUIRED: Mapping[str, frozenset[str]] = {
    "CUSTOMERS": frozenset(
        ["customer_id", "customer_number", "full_name", "email", "created_at", "updated_at"]
    ),
    "ACCOUNTS": frozenset(
        [
            "account_id",
            "account_number",
            "customer_id",
            "account_type",
            "currency",
            "current_balance",
            "credit_limit",
            "status",
            "opened_at",
            "updated_at",
        ]
    ),
    "TRANSACTIONS": frozenset(
        [
            "transaction_id",
            "transaction_reference",
            "account_id",
            "transaction_type",
            "amount",
            "currency",
            "balance_after",
            "transaction_date",
            "posting_date",
            "channel",
        ]
    ),
    "TRANSFERS": frozenset(
        [
            "transfer_id",
            "transfer_reference",
            "source_account_id",
            "target_account_id",
            "amount",
            "currency",
            "initiated_at",
            "status",
        ]
    ),
    "REVERSALS": frozenset(
        [
            "reversal_id",
            "reversal_reference",
            "original_transaction_id",
            "reversal_transaction_id",
            "amount",
            "reversed_at",
            "reason",
            "approved_by",
        ]
    ),
}

# A nullable column (not in REQUIRED) may be null; otherwise it must hold one of the values.
ENUMS: Mapping[tuple[str, str], frozenset[str]] = {
    ("CUSTOMERS", "risk_rating"): frozenset(["LOW", "MEDIUM", "HIGH"]),
    ("ACCOUNTS", "account_type"): frozenset(["SAVINGS", "CURRENT", "CREDIT"]),
    ("ACCOUNTS", "status"): frozenset(["ACTIVE", "FROZEN", "CLOSED"]),
    ("TRANSACTIONS", "transaction_type"): frozenset(
        ["DEPOSIT", "WITHDRAWAL", "TRANSFER_DR", "TRANSFER_CR", "REVERSAL"]
    ),
    ("TRANSACTIONS", "channel"): frozenset(["ATM", "ONLINE", "BRANCH", "MOBILE", "POS", "SYSTEM"]),
    ("TRANSFERS", "status"): frozenset(["PENDING", "COMPLETED", "FAILED", "REVERSED"]),
}

# Timestamps that must fall between MIN_DATE and the end of the processed day.
DATE_COLUMNS: Mapping[str, tuple[str, ...]] = {
    "CUSTOMERS": ("created_at", "updated_at"),
    "ACCOUNTS": ("opened_at", "updated_at"),
    "TRANSACTIONS": ("transaction_date",),
    "TRANSFERS": ("initiated_at", "completed_at"),
    "REVERSALS": ("reversed_at",),
}

# (column, referenced table, referenced column), checked against every Silver day of that table.
FOREIGN_KEYS: Mapping[str, tuple[tuple[str, str, str], ...]] = {
    "CUSTOMERS": (),
    "ACCOUNTS": (("customer_id", "CUSTOMERS", "customer_id"),),
    "TRANSACTIONS": (
        ("account_id", "ACCOUNTS", "account_id"),
        ("transfer_id", "TRANSFERS", "transfer_id"),
        ("reversal_of_transaction_id", "TRANSACTIONS", "transaction_id"),
    ),
    "TRANSFERS": (
        ("source_account_id", "ACCOUNTS", "account_id"),
        ("target_account_id", "ACCOUNTS", "account_id"),
    ),
    "REVERSALS": (
        ("original_transaction_id", "TRANSACTIONS", "transaction_id"),
        ("reversal_transaction_id", "TRANSACTIONS", "transaction_id"),
    ),
}
