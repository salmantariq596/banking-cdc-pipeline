"""Initial load: customers, accounts and N days of chronological history.

Resumable: every identifier and reference is derived from the seed, so re-running with the same
``seed`` and ``end_date`` replays already-applied operations as no-ops (procedure idempotency).
"""

from __future__ import annotations

import logging
import random
import time
from collections import Counter
from dataclasses import dataclass, field
from datetime import UTC, date, datetime
from datetime import time as dtime
from decimal import Decimal

from banking_cdc.generator import profiles
from banking_cdc.generator.gateway import BankingGateway
from banking_cdc.generator.history import HistoryPlanner, PlannedReversal
from banking_cdc.generator.model import (
    AccountRef,
    BankingError,
    PostTransaction,
    PostTransfer,
    ReverseTransaction,
)

logger = logging.getLogger(__name__)


@dataclass(frozen=True, slots=True)
class SeedConfig:
    customers: int = 10_000
    accounts: int = 20_000
    days: int = 90
    min_per_day: int = 1_000
    max_per_day: int = 5_000
    seed: int = 42
    end_date: date | None = None  # history covers [end_date - days, end_date); default today (UTC)

    def __post_init__(self) -> None:
        if self.customers <= 0 or self.days <= 0:
            raise ValueError("customers and days must be positive")
        if not 0 < self.min_per_day <= self.max_per_day:
            raise ValueError("require 0 < min_per_day <= max_per_day")


@dataclass(slots=True)
class SeedReport:
    customers: int = 0
    accounts: int = 0
    operations: Counter[str] = field(default_factory=Counter)
    replays: int = 0
    rejections: Counter[int] = field(default_factory=Counter)
    elapsed_seconds: float = 0.0
    expected_balances: dict[int, Decimal] = field(default_factory=dict)

    @property
    def total_operations(self) -> int:
        return sum(self.operations.values())


def run_seed(
    gateway: BankingGateway, config: SeedConfig, progress_every: int = 10_000
) -> SeedReport:
    """Load customers, accounts and history through ``gateway``. Returns counts for verification."""
    started = time.monotonic()
    report = SeedReport()
    rng = random.Random(config.seed)
    faker = profiles.make_faker(config.seed)

    end_date = config.end_date or datetime.now(tz=UTC).date()
    history_start_date, _ = profiles.history_window(end_date, config.days)
    history_start = datetime.combine(history_start_date, dtime.min, tzinfo=UTC)

    customers = profiles.generate_customers(config.customers, rng, faker, history_start)
    customer_ids = {c.customer_number: gateway.create_customer(c) for c in customers}
    report.customers = len(customer_ids)
    logger.info("customers loaded", extra={"count": report.customers})

    account_profiles = profiles.generate_accounts(customers, config.accounts, rng, history_start)
    refs: list[AccountRef] = []
    opening: dict[int, Decimal] = {}
    # Open accounts in opened_at order so each opening deposit is the account's first posting.
    for profile in sorted(account_profiles, key=lambda a: (a.opened_at, a.account_number)):
        account_id = gateway.open_account(profile, customer_ids[profile.customer_number])
        refs.append(
            AccountRef(account_id, profile.currency, profile.account_type, profile.credit_limit)
        )
        opening[account_id] = profile.opening_deposit
    report.accounts = len(refs)
    logger.info("accounts loaded", extra={"count": report.accounts})

    planner = HistoryPlanner(refs, opening, rng, run_id=f"S{config.seed}")
    transaction_ids: dict[str, int] = {}
    for op in planner.plan(history_start_date, config.days, config.min_per_day, config.max_per_day):
        try:
            _execute(gateway, op, transaction_ids, report)
        except BankingError as exc:
            report.rejections[exc.code] += 1
            if sum(report.rejections.values()) <= 10:
                logger.warning(
                    "planned operation rejected",
                    extra={"code": exc.code, "reference": op.reference, "error": str(exc)},
                )
        if progress_every and report.total_operations % progress_every == 0:
            logger.info("history progress", extra={"operations": report.total_operations})

    report.expected_balances = dict(planner.balances)
    report.elapsed_seconds = round(time.monotonic() - started, 2)
    return report


def _execute(
    gateway: BankingGateway,
    op: PostTransaction | PostTransfer | PlannedReversal,
    transaction_ids: dict[str, int],
    report: SeedReport,
) -> None:
    if isinstance(op, PostTransaction):
        result = gateway.post_transaction(op)
        transaction_ids[op.reference] = result.transaction_id
        report.operations[op.kind.value.lower()] += 1
        report.replays += int(result.is_replay)
    elif isinstance(op, PostTransfer):
        transfer = gateway.post_transfer(op)
        report.operations["transfer"] += 1
        report.replays += int(transfer.is_replay)
    else:
        reversal = gateway.reverse_transaction(
            ReverseTransaction(
                reference=op.reference,
                original_transaction_id=transaction_ids[op.original_reference],
                reason=op.reason,
                approved_by=op.approved_by,
                at=op.at,
            )
        )
        report.operations["reversal"] += 1
        report.replays += int(reversal.is_replay)
