"""Batched commits in the seed: same results as per-operation commits, abort on rejection."""

from __future__ import annotations

import contextlib
import re
from collections.abc import Iterator
from datetime import date
from typing import Any

import pytest

from banking_cdc.generator.memory import InMemoryBank
from banking_cdc.generator.model import (
    CustomerNotFoundError,
    CustomerProfile,
    InsufficientFundsError,
    PostingResult,
    PostTransaction,
    PostTransfer,
    TransferResult,
)
from banking_cdc.generator.seeding import SeedAbortedError, SeedConfig, chunks, run_seed

END = date(2026, 12, 1)


def _config(commit_every: int) -> SeedConfig:
    return SeedConfig(
        customers=25, accounts=50, days=2, min_per_day=30, max_per_day=60,
        seed=11, end_date=END, commit_every=commit_every,
    )  # fmt: skip


class RecordingBank:
    """Wraps InMemoryBank, counting transaction groups and optionally injecting failures."""

    def __init__(
        self,
        fail_on_posting: int | None = None,
        failed_transfers: bool = False,
        fail_on_customer: int | None = None,
    ) -> None:
        self.bank = InMemoryBank()
        self.groups = 0
        self.postings = 0
        self.customers = 0
        self._fail_on_posting = fail_on_posting
        self._failed_transfers = failed_transfers
        self._fail_on_customer = fail_on_customer

    def __getattr__(self, name: str) -> Any:
        return getattr(self.bank, name)

    @contextlib.contextmanager
    def transaction(self) -> Iterator[None]:
        self.groups += 1
        yield

    def create_customer(self, customer: CustomerProfile) -> int:
        self.customers += 1
        if self.customers == self._fail_on_customer:
            raise CustomerNotFoundError("injected rejection")
        return self.bank.create_customer(customer)

    def post_transaction(self, op: PostTransaction) -> PostingResult:
        self.postings += 1
        if self.postings == self._fail_on_posting:
            raise InsufficientFundsError("injected rejection")
        return self.bank.post_transaction(op)

    def post_transfer(self, op: PostTransfer) -> TransferResult:
        if self._failed_transfers:
            return TransferResult(1, "FAILED", None, is_replay=True)
        return self.bank.post_transfer(op)


def test_chunks_splits_lazily_and_keeps_the_remainder() -> None:
    assert list(chunks(range(7), 3)) == [[0, 1, 2], [3, 4, 5], [6]]
    assert list(chunks([], 3)) == []
    infinite = iter(int, 1)  # never ends; chunks must not materialize it
    assert len(next(chunks(infinite, 4))) == 4


def test_commit_every_must_be_positive() -> None:
    with pytest.raises(ValueError, match="commit_every"):
        SeedConfig(commit_every=0)


def test_batched_seed_produces_exactly_the_same_ledger_as_per_operation_commits() -> None:
    per_op, batched = InMemoryBank(), InMemoryBank()

    first = run_seed(per_op, _config(1), progress_every=0)
    second = run_seed(batched, _config(7), progress_every=0)

    assert first.operations == second.operations
    assert first.expected_balances == second.expected_balances
    assert [(e.reference, e.amount, e.balance_after) for e in per_op.entries] == [
        (e.reference, e.amount, e.balance_after) for e in batched.entries
    ]


def test_one_transaction_is_opened_per_group() -> None:
    bank = RecordingBank()
    report = run_seed(bank, _config(10), progress_every=0)  # type: ignore[arg-type]

    customer_groups = -(-25 // 10)
    account_groups = -(-50 // 10)
    history_groups = -(-report.total_operations // 10)
    assert bank.groups == customer_groups + account_groups + history_groups


def test_rejection_aborts_a_batched_seed_and_names_the_operation_and_resume_step() -> None:
    bank = RecordingBank(fail_on_posting=5)
    with pytest.raises(SeedAbortedError, match="Re-run with the same --seed and --end-date") as err:
        run_seed(bank, _config(10), progress_every=0)  # type: ignore[arg-type]
    assert re.search(r"Operation [A-Z]+-S11-\d{10} rejected", str(err.value))


def test_a_rejected_customer_aborts_the_seed_cleanly() -> None:
    bank = RecordingBank(fail_on_customer=3)
    with pytest.raises(SeedAbortedError, match="error 50030"):
        run_seed(bank, _config(10), progress_every=0)  # type: ignore[arg-type]


def test_rejection_is_counted_and_skipped_when_committing_each_operation() -> None:
    bank = RecordingBank(fail_on_posting=5)
    report = run_seed(bank, _config(1), progress_every=0)  # type: ignore[arg-type]
    assert report.rejections == {50003: 1}


def test_a_planned_transfer_reported_as_failed_aborts_a_batched_seed() -> None:
    bank = RecordingBank(failed_transfers=True)
    with pytest.raises(SeedAbortedError, match="diverged from the plan"):
        run_seed(bank, _config(10), progress_every=0)  # type: ignore[arg-type]


def test_failed_transfer_replay_counts_as_a_rejection_when_committing_each_op() -> None:
    bank = RecordingBank(failed_transfers=True)
    report = run_seed(bank, _config(1), progress_every=0)  # type: ignore[arg-type]
    assert report.operations["transfer"] == 0
    assert report.rejections[50000] > 0
