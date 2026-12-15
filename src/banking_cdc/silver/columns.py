"""Silver column types per table, mirroring ``sql/source/020_tables.sql``.

A column that Bronze masks is a pseudonym by now, so it is a string here whatever its source type.
"""

from __future__ import annotations

import datetime as dt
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
        "risk_rating": "string",  # added 2026-12-15 (ADR-0021), not PII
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

# Columns added after events without them were published (ADR-0021). Events of a day up to and
# including the date may lack the column (it is read as null); later days must carry it. Days are
# Kafka-timestamp days (Bronze event_date), so the date is the last day an old-shape event can be
# delivered, not just the cutover day. Keep it while Bronze, Kafka or the Bronze checkpoint can
# still deliver old-shape events for it; move it forward after a rollback to the old instance.
# 2026-12-15: this stack switched at 14:09 UTC and the connector caught up within minutes. A
# database created before the column and migrated later (`make db-init`) must set its own day
# here first: until then its events lack the column, and Silver rejects them for later days.
MAY_BE_MISSING_THROUGH: Mapping[str, Mapping[str, dt.date]] = {
    "CUSTOMERS": {"risk_rating": dt.date(2026, 12, 15)},
}


def required_columns(table: str, day: dt.date) -> list[str]:
    """The columns every event of ``table`` on ``day`` must carry."""
    allowed = MAY_BE_MISSING_THROUGH.get(table, {})
    return [name for name in COLUMNS[table] if name not in allowed or day > allowed[name]]
