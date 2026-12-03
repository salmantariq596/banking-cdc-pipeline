"""Stored-procedure behaviour against a real SQL Server (Task 2 verification).

Prerequisites:  make up && make db-init
Run:            make test-integration
Skips automatically when the database is unreachable.
"""

from __future__ import annotations

import threading
import uuid
from collections.abc import Iterator
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path

import pytest

from banking_cdc.config import ConfigError, SqlServerSettings, load_env_file
from banking_cdc.generator.model import (
    AccountProfile,
    AccountType,
    Channel,
    CrossCurrencyTransferError,
    CustomerProfile,
    IdempotencyConflictError,
    InsufficientFundsError,
    NotReversibleError,
    PostingKind,
    PostTransaction,
    PostTransfer,
    ReverseTransaction,
)

pytestmark = pytest.mark.integration


@pytest.fixture(scope="module")
def settings() -> SqlServerSettings:
    load_env_file(Path(".env"))
    try:
        return SqlServerSettings.from_env()
    except ConfigError as exc:
        pytest.skip(f"SQL Server not configured: {exc}")


@pytest.fixture
def gateway(settings: SqlServerSettings) -> Iterator[object]:
    from banking_cdc.generator.sqlserver import SqlServerGateway

    try:
        gw = SqlServerGateway(settings)
    except Exception as exc:
        pytest.skip(f"SQL Server not reachable: {exc}")
    yield gw
    gw.close()


def _unique(prefix: str) -> str:
    return f"{prefix}{uuid.uuid4().hex[:12].upper()}"


def _account(gw, currency: str = "USD", opening: str = "100.00") -> int:  # type: ignore[no-untyped-def]
    number = _unique("IT")
    customer_id = gw.create_customer(
        CustomerProfile(
            number[:20],
            "Integration Test",
            f"{number.lower()}@example.com",
            "+971500000000",
            None,
            None,
            None,
            datetime.now(tz=UTC),  # type: ignore[arg-type]
        )
    )
    return int(
        gw.open_account(
            AccountProfile(
                _unique("AEIT")[:34],
                number,
                AccountType.SAVINGS,
                currency,
                Decimal("0"),
                Decimal(opening),
                datetime.now(tz=UTC),
            ),
            customer_id,
        )
    )


def test_posting_is_idempotent_and_signed(gateway) -> None:  # type: ignore[no-untyped-def]
    account = _account(gateway)
    op = PostTransaction(
        _unique("R"), account, PostingKind.WITHDRAWAL, Decimal("40"), Channel.ATM, "it"
    )
    first = gateway.post_transaction(op)
    replay = gateway.post_transaction(op)
    assert first.balance_after == Decimal("60.0000")
    assert replay.is_replay
    assert replay.transaction_id == first.transaction_id
    with pytest.raises(IdempotencyConflictError):
        gateway.post_transaction(
            PostTransaction(
                op.reference, account, PostingKind.WITHDRAWAL, Decimal("41"), Channel.ATM, "it"
            )
        )


def test_insufficient_funds_is_rejected(gateway) -> None:  # type: ignore[no-untyped-def]
    account = _account(gateway)
    with pytest.raises(InsufficientFundsError):
        gateway.post_transaction(
            PostTransaction(
                _unique("R"), account, PostingKind.WITHDRAWAL, Decimal("100.01"), Channel.ATM, "it"
            )
        )


def test_transfer_and_full_reversal(gateway) -> None:  # type: ignore[no-untyped-def]
    a, b = _account(gateway), _account(gateway)
    transfer = gateway.post_transfer(
        PostTransfer(_unique("T"), a, b, Decimal("25"), Channel.ONLINE, "it")
    )
    assert transfer.status == "COMPLETED"
    assert transfer.debit_transaction_id is not None

    reversal = gateway.reverse_transaction(
        ReverseTransaction(_unique("V"), transfer.debit_transaction_id, "it", "tester")
    )
    assert len(reversal.reversal_transaction_ids) == 2
    with pytest.raises(NotReversibleError):
        gateway.reverse_transaction(
            ReverseTransaction(_unique("V"), transfer.debit_transaction_id, "it", "tester")
        )


def test_cross_currency_transfer_is_recorded_as_failed(gateway) -> None:  # type: ignore[no-untyped-def]
    usd, eur = _account(gateway, "USD"), _account(gateway, "EUR")
    op = PostTransfer(_unique("T"), usd, eur, Decimal("5"), Channel.ONLINE, "it")
    with pytest.raises(CrossCurrencyTransferError):
        gateway.post_transfer(op)
    assert gateway.post_transfer(op).status == "FAILED"


def test_opposite_concurrent_transfers_do_not_deadlock(settings: SqlServerSettings) -> None:
    """A->B and B->A in parallel: ascending-id lock order must prevent deadlocks (error 1205)."""
    from banking_cdc.generator.sqlserver import SqlServerGateway

    try:
        setup = SqlServerGateway(settings)
    except Exception as exc:
        pytest.skip(f"SQL Server not reachable: {exc}")
    a, b = _account(setup, opening="10000"), _account(setup, opening="10000")
    setup.close()
    errors: list[BaseException] = []

    def worker(source: int, target: int) -> None:
        gw = SqlServerGateway(settings)
        try:
            for _ in range(50):
                gw.post_transfer(
                    PostTransfer(_unique("C"), source, target, Decimal("1"), Channel.ONLINE, "it")
                )
        except BaseException as exc:
            errors.append(exc)
        finally:
            gw.close()

    threads = [threading.Thread(target=worker, args=pair) for pair in ((a, b), (b, a))]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert errors == []


def test_transaction_group_commits_all_operations_together(gateway) -> None:  # type: ignore[no-untyped-def]
    account = _account(gateway)
    first = PostTransaction(
        _unique("G"), account, PostingKind.DEPOSIT, Decimal("10"), Channel.ATM, "it"
    )
    second = PostTransaction(
        _unique("G"), account, PostingKind.DEPOSIT, Decimal("5"), Channel.ATM, "it"
    )
    with gateway.transaction():
        gateway.post_transaction(first)
        gateway.post_transaction(second)
    # Both committed: replaying them changes nothing and reports the final balance.
    assert gateway.post_transaction(second).is_replay
    assert gateway.post_transaction(second).balance_after == Decimal("115.0000")


def test_error_inside_a_group_rolls_back_the_whole_group(gateway) -> None:  # type: ignore[no-untyped-def]
    account = _account(gateway)
    deposit = PostTransaction(
        _unique("G"), account, PostingKind.DEPOSIT, Decimal("10"), Channel.ATM, "it"
    )
    too_much = PostTransaction(
        _unique("G"), account, PostingKind.WITHDRAWAL, Decimal("1000"), Channel.ATM, "it"
    )

    def deposit_then_overdraw() -> None:
        with gateway.transaction():
            gateway.post_transaction(deposit)
            gateway.post_transaction(too_much)

    with pytest.raises(InsufficientFundsError):
        deposit_then_overdraw()
    # The deposit that succeeded inside the group was rolled back with it.
    retried = gateway.post_transaction(deposit)
    assert not retried.is_replay
    assert retried.balance_after == Decimal("110.0000")


def test_rejected_transfer_in_a_group_leaves_no_failed_row(gateway) -> None:  # type: ignore[no-untyped-def]
    """Outside a group a rejected transfer is recorded as FAILED; inside one nothing persists."""
    a, b = _account(gateway), _account(gateway)
    transfer = PostTransfer(_unique("T"), a, b, Decimal("150"), Channel.ONLINE, "it")

    def overdraw_in_group() -> None:
        with gateway.transaction():
            gateway.post_transfer(transfer)

    with pytest.raises(InsufficientFundsError):
        overdraw_in_group()
    # No FAILED row was committed, so once funds exist the same reference completes normally.
    gateway.post_transaction(
        PostTransaction(_unique("G"), a, PostingKind.DEPOSIT, Decimal("100"), Channel.ATM, "it")
    )
    result = gateway.post_transfer(transfer)
    assert result.status == "COMPLETED"
    assert not result.is_replay
