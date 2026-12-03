"""In-memory reference implementation of the banking write path.

Mirrors the rules in ``sql/source/030_procedures.sql`` so that generator logic can be tested
without a database, and so ``--dry-run`` exercises the same rejections the real system would.
Thread-safe: one lock serializes all operations (correctness over throughput).
"""

from __future__ import annotations

import contextlib
import threading
from collections.abc import Iterator
from dataclasses import dataclass, field
from datetime import UTC, datetime
from decimal import Decimal

from banking_cdc.generator.model import (
    AccountNotFoundError,
    AccountProfile,
    AccountRef,
    AccountType,
    AccountUnavailableError,
    BankingError,
    CrossCurrencyTransferError,
    CustomerNotFoundError,
    CustomerProfile,
    IdempotencyConflictError,
    InsufficientFundsError,
    InvalidRequestError,
    NotReversibleError,
    OutOfOrderPostingError,
    PostingKind,
    PostingResult,
    PostTransaction,
    PostTransfer,
    ReversalResult,
    ReverseTransaction,
    TransactionNotFoundError,
    TransferResult,
    UpdateContact,
)


def _now() -> datetime:
    now = datetime.now(tz=UTC)
    return now.replace(microsecond=now.microsecond // 1000 * 1000)


@dataclass(slots=True)
class _Account:
    account_id: int
    customer_id: int
    account_type: AccountType
    currency: str
    credit_limit: Decimal
    balance: Decimal = Decimal("0")
    status: str = "ACTIVE"
    last_posted_at: datetime | None = None


@dataclass(frozen=True, slots=True)
class LedgerEntry:
    """One row of the in-memory TRANSACTIONS table."""

    transaction_id: int
    reference: str
    account_id: int
    transaction_type: str
    amount: Decimal  # signed
    currency: str
    balance_after: Decimal
    at: datetime
    transfer_id: int | None
    reversal_of: int | None


@dataclass(slots=True)
class _Transfer:
    transfer_id: int
    reference: str
    source_account_id: int
    target_account_id: int
    amount: Decimal
    status: str
    legs: list[int] = field(default_factory=list)


class InMemoryBank:
    """A ``BankingGateway`` backed by dictionaries."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._customers: dict[int, dict[str, object]] = {}
        self._customer_ids_by_number: dict[str, int] = {}
        self._accounts: dict[int, _Account] = {}
        self._account_ids_by_number: dict[str, int] = {}
        self._entries: dict[int, LedgerEntry] = {}
        self._entry_ids_by_reference: dict[str, int] = {}
        self._transfers: dict[int, _Transfer] = {}
        self._transfer_ids_by_reference: dict[str, int] = {}
        self._reversed: dict[int, int] = {}  # original id -> reversal id
        self._reversals_by_reference: dict[str, tuple[int, ...]] = {}

    # --- queries used by tests and reconciliation-style checks -------------------------------

    @property
    def entries(self) -> list[LedgerEntry]:
        with self._lock:
            return list(self._entries.values())

    def balance(self, account_id: int) -> Decimal:
        with self._lock:
            return self._accounts[account_id].balance

    def transfer_status(self, transfer_id: int) -> str:
        with self._lock:
            return self._transfers[transfer_id].status

    def freeze(self, account_id: int) -> None:
        with self._lock:
            self._accounts[account_id].status = "FROZEN"

    # --- BankingGateway ----------------------------------------------------------------------

    def create_customer(self, customer: CustomerProfile) -> int:
        with self._lock:
            existing = self._customer_ids_by_number.get(customer.customer_number)
            if existing is not None:
                return existing
            customer_id = len(self._customers) + 1
            self._customers[customer_id] = {
                "email": customer.email,
                "phone_number": customer.phone_number,
                "address": customer.address,
            }
            self._customer_ids_by_number[customer.customer_number] = customer_id
            return customer_id

    def open_account(self, account: AccountProfile, customer_id: int) -> int:
        with self._lock:
            existing = self._account_ids_by_number.get(account.account_number)
            if existing is not None:
                return existing
            if customer_id not in self._customers:
                raise CustomerNotFoundError("Customer not found.")
            if account.opening_deposit < 0:
                raise InvalidRequestError("opening_deposit must be zero or positive.", 50012)
            account_id = len(self._accounts) + 1
            self._accounts[account_id] = _Account(
                account_id=account_id,
                customer_id=customer_id,
                account_type=account.account_type,
                currency=account.currency,
                credit_limit=account.credit_limit,
            )
            self._account_ids_by_number[account.account_number] = account_id
            if account.opening_deposit > 0:
                self._post(
                    account_id,
                    "DEPOSIT",
                    account.opening_deposit,
                    f"OPEN-{account.account_number}",
                    account.opened_at,
                )
            return account_id

    def post_transaction(self, op: PostTransaction) -> PostingResult:
        if op.amount <= 0:
            raise InvalidRequestError("amount must be a positive magnitude.", 50012)
        signed = op.amount if op.kind is PostingKind.DEPOSIT else -op.amount
        with self._lock:
            existing_id = self._entry_ids_by_reference.get(op.reference)
            if existing_id is not None:
                entry = self._entries[existing_id]
                if entry.account_id != op.account_id or entry.amount != signed:
                    raise IdempotencyConflictError("transaction_reference reused.")
                return PostingResult(entry.transaction_id, entry.balance_after, is_replay=True)
            entry = self._post(op.account_id, op.kind.value, signed, op.reference, op.at or _now())
            return PostingResult(entry.transaction_id, entry.balance_after, is_replay=False)

    def post_transfer(self, op: PostTransfer) -> TransferResult:
        if op.amount <= 0:
            raise InvalidRequestError("amount must be a positive magnitude.", 50012)
        if op.source_account_id == op.target_account_id:
            raise InvalidRequestError("source and target must differ.", 50014)
        with self._lock:
            existing_id = self._transfer_ids_by_reference.get(op.reference)
            if existing_id is not None:
                existing = self._transfers[existing_id]
                if (
                    existing.source_account_id != op.source_account_id
                    or existing.target_account_id != op.target_account_id
                    or existing.amount != op.amount
                ):
                    raise IdempotencyConflictError("transfer_reference reused.")
                debit_leg = existing.legs[0] if existing.legs else None
                return TransferResult(
                    existing.transfer_id, existing.status, debit_leg, is_replay=True
                )

            source = self._accounts.get(op.source_account_id)
            target = self._accounts.get(op.target_account_id)
            if source is None or target is None:
                raise AccountNotFoundError("Account not found.")
            transfer_id = len(self._transfers) + 1
            at = op.at or _now()
            try:
                if source.currency != target.currency:
                    raise CrossCurrencyTransferError("Cross-currency transfers are not supported.")
                # Validate both legs before mutating, which is what the SQL rollback guarantees.
                self._check_posting(source, -op.amount, at)
                self._check_posting(target, op.amount, at)
            except (AccountUnavailableError, InsufficientFundsError, CrossCurrencyTransferError):
                self._transfers[transfer_id] = _Transfer(
                    transfer_id,
                    op.reference,
                    source.account_id,
                    target.account_id,
                    op.amount,
                    "FAILED",
                )
                self._transfer_ids_by_reference[op.reference] = transfer_id
                raise
            transfer = _Transfer(
                transfer_id,
                op.reference,
                source.account_id,
                target.account_id,
                op.amount,
                "COMPLETED",
            )
            self._transfers[transfer_id] = transfer
            self._transfer_ids_by_reference[op.reference] = transfer_id
            debit = self._post(
                source.account_id, "TRANSFER_DR", -op.amount, f"{op.reference}-DR", at, transfer_id
            )
            credit = self._post(
                target.account_id, "TRANSFER_CR", op.amount, f"{op.reference}-CR", at, transfer_id
            )
            transfer.legs = [debit.transaction_id, credit.transaction_id]
            return TransferResult(transfer_id, "COMPLETED", debit.transaction_id, is_replay=False)

    def reverse_transaction(self, op: ReverseTransaction) -> ReversalResult:
        with self._lock:
            if op.reference in self._reversals_by_reference:
                return ReversalResult(self._reversals_by_reference[op.reference], is_replay=True)
            original = self._entries.get(op.original_transaction_id)
            if original is None:
                raise TransactionNotFoundError("Original transaction not found.")
            if original.transaction_type == "REVERSAL":
                raise NotReversibleError("A reversal cannot be reversed.", 50006)
            if original.transfer_id is not None:
                legs = [self._entries[i] for i in self._transfers[original.transfer_id].legs]
            else:
                legs = [original]
            if any(leg.transaction_id in self._reversed for leg in legs):
                raise NotReversibleError("Transaction has already been reversed.", 50007)
            at = op.at or _now()
            for leg in legs:  # validate all before mutating
                self._check_posting(self._accounts[leg.account_id], -leg.amount, at)
            new_ids: list[int] = []
            for leg in sorted(legs, key=lambda e: e.transaction_id):
                entry = self._post(
                    leg.account_id,
                    "REVERSAL",
                    -leg.amount,
                    f"{op.reference}-{leg.transaction_id}",
                    at,
                    leg.transfer_id,
                    reversal_of=leg.transaction_id,
                )
                self._reversed[leg.transaction_id] = entry.transaction_id
                new_ids.append(entry.transaction_id)
            if original.transfer_id is not None:
                self._transfers[original.transfer_id].status = "REVERSED"
            self._reversals_by_reference[op.reference] = tuple(new_ids)
            return ReversalResult(tuple(new_ids), is_replay=False)

    def update_contact(self, op: UpdateContact) -> None:
        if op.email is None and op.phone_number is None and op.address is None:
            raise InvalidRequestError("At least one contact field must be provided.", 50016)
        with self._lock:
            customer = self._customers.get(op.customer_id)
            if customer is None:
                raise CustomerNotFoundError("Customer not found.")
            for key in ("email", "phone_number", "address"):
                value = getattr(op, key)
                if value is not None:
                    customer[key] = value

    def list_accounts(self) -> list[AccountRef]:
        with self._lock:
            return [
                AccountRef(a.account_id, a.currency, a.account_type, a.credit_limit)
                for a in self._accounts.values()
                if a.status == "ACTIVE"
            ]

    def list_customer_ids(self) -> list[int]:
        with self._lock:
            return list(self._customers)

    @contextlib.contextmanager
    def transaction(self) -> Iterator[None]:
        """Grouping is a no-op here: the in-memory bank cannot roll back, which is acceptable
        because the seed aborts on any error inside a group and the bank is discarded."""
        yield

    def close(self) -> None:
        """Nothing to release."""

    # --- internals (caller holds the lock) ----------------------------------------------------

    def _check_posting(self, account: _Account, signed: Decimal, at: datetime) -> None:
        if account.status == "CLOSED":
            raise AccountUnavailableError("Account is closed.")
        if account.status == "FROZEN" and signed < 0:
            raise AccountUnavailableError("Account is frozen; debits are not allowed.")
        if account.last_posted_at is not None and at < account.last_posted_at:
            raise OutOfOrderPostingError("Posting is earlier than the latest transaction.")
        if account.balance + signed < -account.credit_limit:
            raise InsufficientFundsError("Insufficient funds.")

    def _post(
        self,
        account_id: int,
        transaction_type: str,
        signed: Decimal,
        reference: str,
        at: datetime,
        transfer_id: int | None = None,
        reversal_of: int | None = None,
    ) -> LedgerEntry:
        account = self._accounts.get(account_id)
        if account is None:
            raise AccountNotFoundError("Account not found.")
        self._check_posting(account, signed, at)
        if reference in self._entry_ids_by_reference:
            raise BankingError("duplicate transaction_reference", 2627)
        account.balance += signed
        account.last_posted_at = at
        entry = LedgerEntry(
            transaction_id=len(self._entries) + 1,
            reference=reference,
            account_id=account_id,
            transaction_type=transaction_type,
            amount=signed,
            currency=account.currency,
            balance_after=account.balance,
            at=at,
            transfer_id=transfer_id,
            reversal_of=reversal_of,
        )
        self._entries[entry.transaction_id] = entry
        self._entry_ids_by_reference[reference] = entry.transaction_id
        return entry
