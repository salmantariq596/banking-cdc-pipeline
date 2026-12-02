"""Profiles, history planning, seeding and simulation against the in-memory reference bank."""

from __future__ import annotations

import random
import re
import threading
from collections import defaultdict
from datetime import UTC, date, datetime
from decimal import Decimal

import pytest
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st

from banking_cdc.generator import profiles
from banking_cdc.generator.history import HistoryPlanner, Mix, PlannedReversal
from banking_cdc.generator.memory import InMemoryBank
from banking_cdc.generator.model import (
    AccountRef,
    AccountType,
    PostTransaction,
    PostTransfer,
    ReverseTransaction,
)
from banking_cdc.generator.seeding import SeedConfig, run_seed
from banking_cdc.generator.simulator import Simulator, SimulatorConfig, TokenBucket

HISTORY_START = datetime(2026, 9, 1, tzinfo=UTC)
EMAIL = re.compile(r"^[^@\s]+@[^@\s]+\.[^@\s]+$")


def _ledger_invariants(bank: InMemoryBank) -> None:
    """The reconciliation identities from ADR-0002 must hold for any sequence of operations."""
    per_account: dict[int, Decimal] = defaultdict(Decimal)
    per_transfer: dict[int, Decimal] = defaultdict(Decimal)
    reversed_once: set[int] = set()
    for entry in bank.entries:
        per_account[entry.account_id] += entry.amount
        assert entry.balance_after == per_account[entry.account_id]
        if entry.transfer_id is not None:
            per_transfer[entry.transfer_id] += entry.amount
        if entry.reversal_of is not None:
            assert entry.reversal_of not in reversed_once
            reversed_once.add(entry.reversal_of)
    for account_id, total in per_account.items():
        assert bank.balance(account_id) == total
    assert all(total == 0 for total in per_transfer.values())


# --- profiles -------------------------------------------------------------------------------


@given(customers=st.integers(1, 200), data=st.data())
def test_account_allocation_is_exact_and_bounded(customers: int, data: st.DataObject) -> None:
    accounts = data.draw(st.integers(customers, customers * 3))
    counts = profiles.allocate_account_counts(customers, accounts, random.Random(1))
    assert sum(counts) == accounts
    assert all(1 <= c <= 3 for c in counts)


def test_account_allocation_rejects_impossible_totals() -> None:
    with pytest.raises(ValueError, match="between"):
        profiles.allocate_account_counts(10, 31, random.Random(1))


def test_profiles_are_deterministic_and_fit_the_schema() -> None:
    def build() -> tuple[list, list]:  # type: ignore[type-arg]
        rng = random.Random(7)
        faker = profiles.make_faker(7)
        customers = profiles.generate_customers(50, rng, faker, HISTORY_START)
        return customers, profiles.generate_accounts(customers, 100, rng, HISTORY_START)

    customers, accounts = build()
    assert build() == (customers, accounts)
    for c in customers:
        assert len(c.customer_number) <= 20
        assert len(c.full_name) <= 200
        assert len(c.address) <= 500
        assert EMAIL.match(c.email)
        assert len(c.email) <= 254
        assert len(c.phone_number) <= 20
        assert c.created_at < HISTORY_START
    for a in accounts:
        assert a.opened_at < HISTORY_START
        if a.account_type is AccountType.CREDIT:
            assert a.opening_deposit == 0
            assert a.credit_limit > 0
        else:
            assert a.opening_deposit >= Decimal("50")
            assert a.credit_limit == 0


def test_history_window_validation() -> None:
    assert profiles.history_window(date(2026, 12, 3), 90) == (date(2026, 9, 4), date(2026, 12, 3))
    with pytest.raises(ValueError, match="positive"):
        profiles.history_window(date(2026, 12, 3), 0)


def test_mix_validation() -> None:
    with pytest.raises(ValueError, match="non-negative"):
        Mix(0, 0, 0, 0)


# --- planner: every planned operation must be accepted ----------------------------------------


def _bank_with_accounts(
    seed: int, customers: int, accounts: int
) -> tuple[InMemoryBank, HistoryPlanner]:
    bank = InMemoryBank()
    rng = random.Random(seed)
    faker = profiles.make_faker(seed)
    people = profiles.generate_customers(customers, rng, faker, HISTORY_START)
    ids = {c.customer_number: bank.create_customer(c) for c in people}
    refs, opening = [], {}
    for p in sorted(
        profiles.generate_accounts(people, accounts, rng, HISTORY_START), key=lambda a: a.opened_at
    ):
        account_id = bank.open_account(p, ids[p.customer_number])
        refs.append(AccountRef(account_id, p.currency, p.account_type, p.credit_limit))
        opening[account_id] = p.opening_deposit
    return bank, HistoryPlanner(refs, opening, rng, run_id="T", mix=Mix(30, 35, 25, 10))


@settings(max_examples=25, deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(seed=st.integers(0, 10_000))
def test_planned_history_is_always_accepted(seed: int) -> None:
    bank, planner = _bank_with_accounts(seed, customers=8, accounts=16)
    ids: dict[str, int] = {}
    last_at = None
    for op in planner.plan(HISTORY_START.date(), days=2, min_per_day=20, max_per_day=60):
        assert last_at is None or op.at >= last_at  # chronological
        last_at = op.at
        if isinstance(op, PostTransaction):
            ids[op.reference] = bank.post_transaction(op).transaction_id
        elif isinstance(op, PostTransfer):
            assert bank.post_transfer(op).status == "COMPLETED"
        else:
            assert isinstance(op, PlannedReversal)
            bank.reverse_transaction(
                ReverseTransaction(
                    op.reference, ids[op.original_reference], op.reason, op.approved_by, op.at
                )
            )
    for account_id, expected in planner.balances.items():
        assert bank.balance(account_id) == expected
    _ledger_invariants(bank)


# --- seeding --------------------------------------------------------------------------------


def test_seed_is_accepted_and_resumable() -> None:
    bank = InMemoryBank()
    config = SeedConfig(
        customers=30,
        accounts=60,
        days=3,
        min_per_day=40,
        max_per_day=80,
        seed=3,
        end_date=date(2026, 12, 1),
    )

    first = run_seed(bank, config, progress_every=0)

    assert first.customers == 30
    assert first.accounts == 60
    assert not first.rejections
    assert first.replays == 0
    assert first.expected_balances == {a: bank.balance(a) for a in first.expected_balances}
    entries_after_first = len(bank.entries)

    second = run_seed(bank, config, progress_every=0)  # e.g. after a crash: everything replays

    assert second.replays == second.total_operations
    assert len(bank.entries) == entries_after_first
    _ledger_invariants(bank)


# --- simulator ------------------------------------------------------------------------------


def test_token_bucket_paces_requests() -> None:
    now = [0.0]
    bucket = TokenBucket(rate=10, capacity=1, clock=lambda: now[0])
    assert bucket.try_acquire() == 0.0
    assert bucket.try_acquire() == pytest.approx(0.1)
    now[0] += 0.1
    assert bucket.try_acquire() == 0.0
    with pytest.raises(ValueError, match="positive"):
        TokenBucket(rate=0)


def test_token_bucket_acquire_stops_when_signalled() -> None:
    stop = threading.Event()
    stop.set()
    assert TokenBucket(rate=1, capacity=1).acquire(stop) is False


def test_simulator_respects_rate_and_keeps_the_ledger_consistent() -> None:
    bank = InMemoryBank()
    run_seed(
        bank,
        SeedConfig(
            customers=20,
            accounts=40,
            days=1,
            min_per_day=5,
            max_per_day=5,
            end_date=date(2026, 12, 1),
        ),
        progress_every=0,
    )

    stats = Simulator(
        lambda: bank, SimulatorConfig(tps=200, duration_seconds=1.0, workers=4, seed=1)
    ).run()

    attempted = stats.total_succeeded + sum(stats.rejected.values())
    assert attempted > 50
    assert attempted <= 200 * stats.elapsed_seconds + 25  # paced by the bucket (+ initial burst)
    assert stats.infrastructure_errors == 0
    assert {"deposit", "withdrawal"} <= set(stats.succeeded)
    assert stats.latency_percentile(95) >= stats.latency_percentile(50) >= 0
    _ledger_invariants(bank)


def test_simulator_config_validation() -> None:
    with pytest.raises(ValueError, match="positive"):
        SimulatorConfig(tps=0)
    with pytest.raises(ValueError, match="contact_update_ratio"):
        SimulatorConfig(contact_update_ratio=1.5)
