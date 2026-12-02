"""The in-memory bank must enforce the same rules as sql/source/030_procedures.sql."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from decimal import Decimal

import pytest

from banking_cdc.generator.memory import InMemoryBank
from banking_cdc.generator.model import (
    AccountNotFoundError,
    AccountProfile,
    AccountType,
    AccountUnavailableError,
    Channel,
    CrossCurrencyTransferError,
    CustomerNotFoundError,
    CustomerProfile,
    IdempotencyConflictError,
    InsufficientFundsError,
    InvalidRequestError,
    NotReversibleError,
    OutOfOrderPostingError,
    PostingKind,
    PostTransaction,
    PostTransfer,
    ReverseTransaction,
    TransactionNotFoundError,
    UpdateContact,
)

T0 = datetime(2026, 1, 1, tzinfo=UTC)
CH = Channel


def _customer(bank: InMemoryBank, number: str = "CUST00000001") -> int:
    return bank.create_customer(
        CustomerProfile(
            number,
            "Test User",
            "t@example.com",
            "+971500000000",
            "784-1990-0000001-1",
            T0.date().replace(year=1990),
            "Somewhere",
            T0,
        )
    )


def _account(
    bank: InMemoryBank,
    customer_id: int,
    number: str,
    *,
    currency: str = "USD",
    opening: str = "100",
    account_type: AccountType = AccountType.SAVINGS,
    limit: str = "0",
) -> int:
    return bank.open_account(
        AccountProfile(
            number, "CUST00000001", account_type, currency, Decimal(limit), Decimal(opening), T0
        ),
        customer_id,
    )


def _post(
    ref: str, account_id: int, kind: PostingKind, amount: str, at: datetime | None = None
) -> PostTransaction:
    return PostTransaction(
        ref,
        account_id,
        kind,
        Decimal(amount),
        Channel.MOBILE,
        "test",
        at or T0 + timedelta(hours=1),
    )


@pytest.fixture
def bank() -> InMemoryBank:
    return InMemoryBank()


def test_opening_deposit_is_a_real_transaction(bank: InMemoryBank) -> None:
    account = _account(bank, _customer(bank), "A1", opening="250.00")
    assert bank.balance(account) == Decimal("250.00")
    assert [e.amount for e in bank.entries] == [Decimal("250.00")]


def test_withdrawal_is_signed_negative_and_updates_balance(bank: InMemoryBank) -> None:
    account = _account(bank, _customer(bank), "A1")
    result = bank.post_transaction(_post("R1", account, PostingKind.WITHDRAWAL, "40"))
    assert result.balance_after == Decimal("60")
    assert bank.entries[-1].amount == Decimal("-40")


def test_insufficient_funds_leaves_balance_unchanged(bank: InMemoryBank) -> None:
    account = _account(bank, _customer(bank), "A1")
    with pytest.raises(InsufficientFundsError):
        bank.post_transaction(_post("R1", account, PostingKind.WITHDRAWAL, "100.01"))
    assert bank.balance(account) == Decimal("100")


def test_credit_account_can_go_negative_down_to_its_limit(bank: InMemoryBank) -> None:
    account = _account(
        bank, _customer(bank), "C1", opening="0", account_type=AccountType.CREDIT, limit="500"
    )
    bank.post_transaction(_post("R1", account, PostingKind.WITHDRAWAL, "500"))
    assert bank.balance(account) == Decimal("-500")
    with pytest.raises(InsufficientFundsError):
        bank.post_transaction(
            _post("R2", account, PostingKind.WITHDRAWAL, "0.01", T0 + timedelta(hours=2))
        )


def test_replay_returns_original_and_conflict_is_detected(bank: InMemoryBank) -> None:
    account = _account(bank, _customer(bank), "A1")
    first = bank.post_transaction(_post("R1", account, PostingKind.DEPOSIT, "10"))
    replay = bank.post_transaction(_post("R1", account, PostingKind.DEPOSIT, "10"))
    assert replay.is_replay
    assert replay.transaction_id == first.transaction_id
    assert bank.balance(account) == Decimal("110")
    with pytest.raises(IdempotencyConflictError):
        bank.post_transaction(_post("R1", account, PostingKind.DEPOSIT, "11"))


def test_out_of_order_posting_is_rejected(bank: InMemoryBank) -> None:
    account = _account(bank, _customer(bank), "A1")
    bank.post_transaction(_post("R1", account, PostingKind.DEPOSIT, "10", T0 + timedelta(hours=5)))
    with pytest.raises(OutOfOrderPostingError):
        bank.post_transaction(
            _post("R2", account, PostingKind.DEPOSIT, "10", T0 + timedelta(hours=4))
        )


def test_frozen_account_accepts_credits_but_not_debits(bank: InMemoryBank) -> None:
    account = _account(bank, _customer(bank), "A1")
    bank.freeze(account)
    bank.post_transaction(_post("R1", account, PostingKind.DEPOSIT, "5"))
    with pytest.raises(AccountUnavailableError):
        bank.post_transaction(
            _post("R2", account, PostingKind.WITHDRAWAL, "5", T0 + timedelta(hours=2))
        )


def test_invalid_amounts_and_unknown_accounts(bank: InMemoryBank) -> None:
    with pytest.raises(InvalidRequestError):
        bank.post_transaction(_post("R1", 1, PostingKind.DEPOSIT, "0"))
    with pytest.raises(AccountNotFoundError):
        bank.post_transaction(_post("R1", 999, PostingKind.DEPOSIT, "1"))


def test_transfer_creates_two_legs_that_net_to_zero(bank: InMemoryBank) -> None:
    customer = _customer(bank)
    a, b = _account(bank, customer, "A1"), _account(bank, customer, "A2")
    result = bank.post_transfer(
        PostTransfer("T1", a, b, Decimal("30"), CH.MOBILE, "t", T0 + timedelta(hours=1))
    )
    legs = [e for e in bank.entries if e.transfer_id == result.transfer_id]
    assert sorted(e.transaction_type for e in legs) == ["TRANSFER_CR", "TRANSFER_DR"]
    assert sum(e.amount for e in legs) == 0
    assert (bank.balance(a), bank.balance(b)) == (Decimal("70"), Decimal("130"))


def test_rejected_transfer_is_recorded_as_failed_and_replays_as_failed(bank: InMemoryBank) -> None:
    customer = _customer(bank)
    usd, eur = _account(bank, customer, "A1"), _account(bank, customer, "A2", currency="EUR")
    op = PostTransfer("T1", usd, eur, Decimal("10"), CH.MOBILE, "t", T0 + timedelta(hours=1))
    with pytest.raises(CrossCurrencyTransferError):
        bank.post_transfer(op)
    replay = bank.post_transfer(op)
    assert replay.status == "FAILED"
    assert replay.is_replay
    assert replay.debit_transaction_id is None
    assert bank.balance(usd) == Decimal("100")


def test_transfer_to_self_is_invalid(bank: InMemoryBank) -> None:
    a = _account(bank, _customer(bank), "A1")
    with pytest.raises(InvalidRequestError):
        bank.post_transfer(PostTransfer("T1", a, a, Decimal("1"), CH.MOBILE, "t"))


def test_reversing_a_transfer_reverses_both_legs_once(bank: InMemoryBank) -> None:
    customer = _customer(bank)
    a, b = _account(bank, customer, "A1"), _account(bank, customer, "A2")
    transfer = bank.post_transfer(
        PostTransfer("T1", a, b, Decimal("30"), CH.MOBILE, "t", T0 + timedelta(hours=1))
    )
    assert transfer.debit_transaction_id is not None

    result = bank.reverse_transaction(
        ReverseTransaction(
            "V1", transfer.debit_transaction_id, "dispute", "ops", T0 + timedelta(hours=2)
        )
    )

    assert len(result.reversal_transaction_ids) == 2
    assert (bank.balance(a), bank.balance(b)) == (Decimal("100"), Decimal("100"))
    assert bank.transfer_status(transfer.transfer_id) == "REVERSED"
    assert sum(e.amount for e in bank.entries if e.transfer_id == transfer.transfer_id) == 0
    assert bank.reverse_transaction(
        ReverseTransaction("V1", transfer.debit_transaction_id, "d", "ops")
    ).is_replay
    with pytest.raises(NotReversibleError):
        bank.reverse_transaction(
            ReverseTransaction("V2", transfer.debit_transaction_id, "d", "ops")
        )
    with pytest.raises(NotReversibleError):
        bank.reverse_transaction(
            ReverseTransaction("V3", result.reversal_transaction_ids[0], "d", "ops")
        )


def test_reversal_of_unknown_transaction(bank: InMemoryBank) -> None:
    with pytest.raises(TransactionNotFoundError):
        bank.reverse_transaction(ReverseTransaction("V1", 42, "d", "ops"))


def test_contact_update_rules(bank: InMemoryBank) -> None:
    customer = _customer(bank)
    bank.update_contact(UpdateContact(customer, email="new@example.com"))
    with pytest.raises(InvalidRequestError):
        bank.update_contact(UpdateContact(customer))
    with pytest.raises(CustomerNotFoundError):
        bank.update_contact(UpdateContact(999, email="x@example.com"))
    assert _customer(bank) == customer  # create is idempotent on customer_number
