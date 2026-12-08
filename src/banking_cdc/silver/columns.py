"""Silver column types per table, mirroring ``sql/source/020_tables.sql``.

A column that Bronze masks is a pseudonym by now, so it is a string here whatever its source type.
"""

from __future__ import annotations

from collections.abc import Mapping

MONEY = "decimal(19,4)"
# Debezium encodings: DATETIME2(3) is milliseconds since the epoch, DATE is days since the epoch.
EPOCH_MILLIS = "epoch_millis"
EPOCH_DAYS = "epoch_days"

COLUMNS: Mapping[str, Mapping[str, str]] = {
    "CUSTOMERS": {
        "customer_id": "bigint",
        "customer_number": "string",
        "full_name": "string",
        "email": "string",
        "phone_number": "string",
        "national_id": "string",
        "date_of_birth": "string",
        "address": "string",
        "created_at": EPOCH_MILLIS,
        "updated_at": EPOCH_MILLIS,
    },
    "ACCOUNTS": {
        "account_id": "bigint",
        "account_number": "string",
        "customer_id": "bigint",
        "account_type": "string",
        "currency": "string",
        "current_balance": MONEY,
        "credit_limit": MONEY,
        "status": "string",
        "opened_at": EPOCH_MILLIS,
        "updated_at": EPOCH_MILLIS,
    },
    "TRANSACTIONS": {
        "transaction_id": "bigint",
        "transaction_reference": "string",
        "account_id": "bigint",
        "transaction_type": "string",
        "amount": MONEY,
        "currency": "string",
        "balance_after": MONEY,
        "transaction_date": EPOCH_MILLIS,
        "posting_date": EPOCH_DAYS,
        "description": "string",
        "channel": "string",
        "transfer_id": "bigint",
        "reversal_of_transaction_id": "bigint",
    },
    "TRANSFERS": {
        "transfer_id": "bigint",
        "transfer_reference": "string",
        "source_account_id": "bigint",
        "target_account_id": "bigint",
        "amount": MONEY,
        "currency": "string",
        "initiated_at": EPOCH_MILLIS,
        "completed_at": EPOCH_MILLIS,
        "status": "string",
        "description": "string",
    },
    "REVERSALS": {
        "reversal_id": "bigint",
        "reversal_reference": "string",
        "original_transaction_id": "bigint",
        "reversal_transaction_id": "bigint",
        "amount": MONEY,
        "reversed_at": EPOCH_MILLIS,
        "reason": "string",
        "approved_by": "string",
    },
}

PRIMARY_KEY: Mapping[str, str] = {
    "CUSTOMERS": "customer_id",
    "ACCOUNTS": "account_id",
    "TRANSACTIONS": "transaction_id",
    "TRANSFERS": "transfer_id",
    "REVERSALS": "reversal_id",
}
