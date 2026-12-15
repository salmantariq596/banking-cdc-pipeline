"""Static PII masking applied to CDC row images before they reach the lake (ADR-0004).

Fail closed: only the columns listed in ``SAFE_COLUMNS`` pass through. Any other column, including
one added to the source later, is pseudonymized until someone reviews it and adds it to the list.
Pseudonyms are keyed HMAC-SHA256, so equal values stay equal (joins and SCD2 change detection
still work) and cannot be reversed without the key.
"""

from __future__ import annotations

import hashlib
import hmac
from collections.abc import Mapping

# Caller-supplied text (description, reason, the *_reference columns) is left out on purpose:
# nothing at the source stops a caller typing PII there.
SAFE_COLUMNS: Mapping[str, frozenset[str]] = {
    # risk_rating: a bank-assigned LOW/MEDIUM/HIGH class, reviewed as not PII (ADR-0021)
    "CUSTOMERS": frozenset(
        {"customer_id", "customer_number", "created_at", "updated_at", "risk_rating"}
    ),
    "ACCOUNTS": frozenset(
        [
            "account_id",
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
            "account_id",
            "transaction_type",
            "amount",
            "currency",
            "balance_after",
            "transaction_date",
            "posting_date",
            "channel",
            "transfer_id",
            "reversal_of_transaction_id",
        ]
    ),
    "TRANSFERS": frozenset(
        [
            "transfer_id",
            "source_account_id",
            "target_account_id",
            "amount",
            "currency",
            "initiated_at",
            "completed_at",
            "status",
        ]
    ),
    "REVERSALS": frozenset(
        [
            "reversal_id",
            "original_transaction_id",
            "reversal_transaction_id",
            "amount",
            "reversed_at",
            "approved_by",
        ]
    ),
}

# sp_open_account builds the opening deposit's reference as 'OPEN-' + account_number.
_OPENING_PREFIX = "OPEN-"
_MIN_KEY_LENGTH = 32


def load_key(value: str) -> bytes:
    """Validate ``PII_HMAC_KEY``; the public placeholder from ``.env.example`` is refused."""
    key = value.encode("utf-8")
    if len(key) < _MIN_KEY_LENGTH or value.startswith("CHANGE_ME"):
        raise ValueError(f"PII_HMAC_KEY must be a secret of at least {_MIN_KEY_LENGTH} characters")
    return key


def pseudonym(value: object, key: bytes) -> str:
    """Deterministic keyed pseudonym of a non-null value."""
    if len(key) < _MIN_KEY_LENGTH:
        raise ValueError(f"PII_HMAC_KEY must be at least {_MIN_KEY_LENGTH} bytes")
    return hmac.new(key, str(value).encode("utf-8"), hashlib.sha256).hexdigest()


def mask_row(table: str, row: Mapping[str, object] | None, key: bytes) -> dict[str, object] | None:
    """Return a masked copy of one ``before`` or ``after`` row image.

    Raises:
        KeyError: for a table with no masking rules, so it cannot land unmasked.
    """
    safe = SAFE_COLUMNS[table]
    if row is None:
        return None
    masked: dict[str, object] = {}
    for column, value in row.items():
        if value is None:
            masked[column] = None
        elif column == "transaction_reference" and str(value).startswith(_OPENING_PREFIX):
            account_number = str(value).removeprefix(_OPENING_PREFIX)
            masked[column] = _OPENING_PREFIX + pseudonym(account_number, key)
        elif column not in safe:
            masked[column] = pseudonym(value, key)
        else:
            masked[column] = value
    return masked
