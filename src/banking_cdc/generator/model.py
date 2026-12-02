"""Domain types for the synthetic core-banking generator.

Amounts are positive magnitudes here; the stored procedures apply the sign (ADR-0002).
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime
from decimal import Decimal
from enum import StrEnum


class AccountType(StrEnum):
    SAVINGS = "SAVINGS"
    CURRENT = "CURRENT"
    CREDIT = "CREDIT"


class Channel(StrEnum):
    ATM = "ATM"
    ONLINE = "ONLINE"
    BRANCH = "BRANCH"
    MOBILE = "MOBILE"
    POS = "POS"


class PostingKind(StrEnum):
    DEPOSIT = "DEPOSIT"
    WITHDRAWAL = "WITHDRAWAL"


@dataclass(frozen=True, slots=True)
class CustomerProfile:
    customer_number: str
    full_name: str
    email: str
    phone_number: str
    national_id: str
    date_of_birth: date
    address: str
    created_at: datetime


@dataclass(frozen=True, slots=True)
class AccountProfile:
    account_number: str
    customer_number: str
    account_type: AccountType
    currency: str
    credit_limit: Decimal
    opening_deposit: Decimal
    opened_at: datetime


@dataclass(frozen=True, slots=True)
class AccountRef:
    """What the generator needs to know about an existing account."""

    account_id: int
    currency: str
    account_type: AccountType
    credit_limit: Decimal


# --- Operations ------------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class PostTransaction:
    reference: str
    account_id: int
    kind: PostingKind
    amount: Decimal
    channel: Channel
    description: str
    at: datetime | None = None  # None = "now" on the server


@dataclass(frozen=True, slots=True)
class PostTransfer:
    reference: str
    source_account_id: int
    target_account_id: int
    amount: Decimal
    channel: Channel
    description: str
    at: datetime | None = None


@dataclass(frozen=True, slots=True)
class ReverseTransaction:
    reference: str
    original_transaction_id: int
    reason: str
    approved_by: str
    at: datetime | None = None


@dataclass(frozen=True, slots=True)
class UpdateContact:
    customer_id: int
    email: str | None = None
    phone_number: str | None = None
    address: str | None = None


# --- Results ---------------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class PostingResult:
    transaction_id: int
    balance_after: Decimal
    is_replay: bool


@dataclass(frozen=True, slots=True)
class TransferResult:
    transfer_id: int
    status: str
    debit_transaction_id: int | None
    is_replay: bool


@dataclass(frozen=True, slots=True)
class ReversalResult:
    reversal_transaction_ids: tuple[int, ...]
    is_replay: bool


# --- Errors (mirror the THROW numbers in sql/source/030_procedures.sql) ------------------------


class BankingError(Exception):
    """A business rule rejected the request. ``code`` is the SQL Server error number."""

    code: int = 50000

    def __init__(self, message: str, code: int | None = None) -> None:
        super().__init__(message)
        if code is not None:
            self.code = code


class AccountNotFoundError(BankingError):
    code = 50001


class AccountUnavailableError(BankingError):
    code = 50002


class InsufficientFundsError(BankingError):
    code = 50003


class OutOfOrderPostingError(BankingError):
    code = 50004


class CrossCurrencyTransferError(BankingError):
    code = 50005


class NotReversibleError(BankingError):
    """Covers 'cannot reverse a reversal' (50006) and 'already reversed' (50007)."""

    code = 50006


class IdempotencyConflictError(BankingError):
    code = 50009


class InvalidRequestError(BankingError):
    code = 50010


class TransactionNotFoundError(BankingError):
    code = 50020


class CustomerNotFoundError(BankingError):
    code = 50030


ERRORS_BY_CODE: dict[int, type[BankingError]] = {
    50001: AccountNotFoundError,
    50002: AccountUnavailableError,
    50003: InsufficientFundsError,
    50004: OutOfOrderPostingError,
    50005: CrossCurrencyTransferError,
    50006: NotReversibleError,
    50007: NotReversibleError,
    50009: IdempotencyConflictError,
    50020: TransactionNotFoundError,
    50030: CustomerNotFoundError,
}


def error_for_code(code: int, message: str) -> BankingError:
    """Map a SQL Server user error number to the matching domain exception."""
    if code in ERRORS_BY_CODE:
        return ERRORS_BY_CODE[code](message, code)
    if 50010 <= code <= 50019:
        return InvalidRequestError(message, code)
    return BankingError(message, code)
