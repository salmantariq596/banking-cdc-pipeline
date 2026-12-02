"""Plan a feasible, chronologically ordered stream of banking operations.

The planner tracks every account's balance itself, so each planned operation is one the stored
procedures will accept: withdrawals and transfers never breach the balance floor, transfers stay
within one currency, and each posting is reversed at most once. A rejection during seeding
therefore means the database and the planner disagree, which is worth investigating.
"""

from __future__ import annotations

import random
from collections.abc import Iterator, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime, time, timedelta
from decimal import Decimal

from banking_cdc.generator import identifiers
from banking_cdc.generator.model import (
    AccountRef,
    Channel,
    PostingKind,
    PostTransaction,
    PostTransfer,
)
from banking_cdc.money import quantize

CHANNEL_WEIGHTS: Mapping[Channel, int] = {
    Channel.MOBILE: 35,
    Channel.ONLINE: 25,
    Channel.ATM: 20,
    Channel.POS: 15,
    Channel.BRANCH: 5,
}
REVERSAL_REASONS: Sequence[str] = (
    "Customer dispute upheld",
    "Duplicate posting",
    "Merchant refund",
    "Operational error",
)
MIN_AMOUNT = Decimal("0.01")


@dataclass(frozen=True, slots=True)
class Mix:
    """Relative weights of operation types."""

    deposit: float
    withdrawal: float
    transfer: float
    reversal: float

    def __post_init__(self) -> None:
        weights = (self.deposit, self.withdrawal, self.transfer, self.reversal)
        if any(w < 0 for w in weights) or sum(weights) <= 0:
            raise ValueError("mix weights must be non-negative and not all zero")

    def choose(self, rng: random.Random) -> str:
        return rng.choices(
            ("deposit", "withdrawal", "transfer", "reversal"),
            weights=(self.deposit, self.withdrawal, self.transfer, self.reversal),
            k=1,
        )[0]


# Task 3: live simulator mix. History has few reversals (they are exceptions, not routine).
SIMULATOR_MIX = Mix(deposit=40, withdrawal=30, transfer=20, reversal=10)
HISTORY_MIX = Mix(deposit=42, withdrawal=33, transfer=23, reversal=2)


@dataclass(frozen=True, slots=True)
class PlannedReversal:
    """A reversal whose original is identified by reference; the executor resolves the id."""

    reference: str
    original_reference: str
    reason: str
    approved_by: str
    at: datetime


PlannedOperation = PostTransaction | PostTransfer | PlannedReversal


def lognormal_amount(rng: random.Random, mu: float, sigma: float, currency: str) -> Decimal:
    """A positive, currency-rounded amount with a realistic long tail."""
    raw = Decimal(str(rng.lognormvariate(mu, sigma)))
    return max(MIN_AMOUNT, quantize(raw, currency))


def choose_channel(rng: random.Random) -> Channel:
    return rng.choices(list(CHANNEL_WEIGHTS), weights=list(CHANNEL_WEIGHTS.values()), k=1)[0]


class HistoryPlanner:
    """Generates operations day by day while keeping a shadow ledger of balances."""

    def __init__(
        self,
        accounts: Sequence[AccountRef],
        opening_balances: Mapping[int, Decimal],
        rng: random.Random,
        run_id: str,
        mix: Mix = HISTORY_MIX,
    ) -> None:
        if not accounts:
            raise ValueError("at least one account is required")
        self._accounts = list(accounts)
        self._by_id = {a.account_id: a for a in accounts}
        self._by_currency: dict[str, list[AccountRef]] = {}
        for account in accounts:
            self._by_currency.setdefault(account.currency, []).append(account)
        self._balances = {
            a.account_id: opening_balances.get(a.account_id, Decimal("0")) for a in accounts
        }
        self._rng = rng
        self._run_id = run_id
        self._mix = mix
        self._sequence = 0
        # Postings that may still be reversed: reference -> (account_id, signed amount).
        self._reversible: dict[str, tuple[int, Decimal]] = {}
        self._reversible_keys: list[str] = []

    @property
    def balances(self) -> Mapping[int, Decimal]:
        """Expected balances after every planned operation is applied."""
        return dict(self._balances)

    def plan(
        self, start: date, days: int, min_per_day: int, max_per_day: int
    ) -> Iterator[PlannedOperation]:
        if not 0 < min_per_day <= max_per_day:
            raise ValueError("require 0 < min_per_day <= max_per_day")
        for offset in range(days):
            day_start = datetime.combine(start + timedelta(days=offset), time.min, tzinfo=UTC)
            count = self._rng.randint(min_per_day, max_per_day)
            # Millisecond precision matches DATETIME2(3); sorting keeps per-account order.
            millis = sorted(self._rng.randrange(86_400_000) for _ in range(count))
            for ms in millis:
                yield self._next(day_start + timedelta(milliseconds=ms))

    # --- internals ---------------------------------------------------------------------------

    def _reference(self, prefix: str) -> str:
        self._sequence += 1
        return identifiers.reference(prefix, self._run_id, self._sequence)

    def _available(self, account: AccountRef) -> Decimal:
        return self._balances[account.account_id] + account.credit_limit

    def _next(self, at: datetime) -> PlannedOperation:
        kind = self._mix.choose(self._rng)
        operation: PlannedOperation | None = None
        if kind == "withdrawal":
            operation = self._withdrawal(at)
        elif kind == "transfer":
            operation = self._transfer(at)
        elif kind == "reversal":
            operation = self._reversal(at)
        return operation or self._deposit(at)

    def _deposit(self, at: datetime) -> PostTransaction:
        account = self._rng.choice(self._accounts)
        amount = lognormal_amount(self._rng, 5.0, 1.0, account.currency)
        reference = self._reference("H")
        self._apply(account.account_id, amount, reference)
        return PostTransaction(
            reference,
            account.account_id,
            PostingKind.DEPOSIT,
            amount,
            choose_channel(self._rng),
            "Deposit",
            at,
        )

    def _withdrawal(self, at: datetime) -> PostTransaction | None:
        account = self._rng.choice(self._accounts)
        available = self._available(account)
        if available < Decimal("1"):
            return None
        amount = min(
            lognormal_amount(self._rng, 4.0, 1.0, account.currency),
            quantize(available * Decimal("0.9"), account.currency),
        )
        if amount < MIN_AMOUNT:
            return None
        reference = self._reference("H")
        self._apply(account.account_id, -amount, reference)
        return PostTransaction(
            reference,
            account.account_id,
            PostingKind.WITHDRAWAL,
            amount,
            choose_channel(self._rng),
            "Withdrawal",
            at,
        )

    def _transfer(self, at: datetime) -> PostTransfer | None:
        source = self._rng.choice(self._accounts)
        peers = self._by_currency[source.currency]
        if len(peers) < 2:
            return None
        target = self._rng.choice(peers)
        if target.account_id == source.account_id:
            return None
        available = self._available(source)
        if available < Decimal("1"):
            return None
        amount = min(
            lognormal_amount(self._rng, 5.0, 1.0, source.currency),
            quantize(available * Decimal("0.8"), source.currency),
        )
        if amount < MIN_AMOUNT:
            return None
        self._balances[source.account_id] -= amount
        self._balances[target.account_id] += amount
        return PostTransfer(
            self._reference("HT"),
            source.account_id,
            target.account_id,
            amount,
            choose_channel(self._rng),
            "Transfer",
            at,
        )

    def _reversal(self, at: datetime) -> PlannedReversal | None:
        if not self._reversible_keys:
            return None
        index = self._rng.randrange(len(self._reversible_keys))
        original_reference = self._reversible_keys[index]
        account_id, signed = self._reversible[original_reference]
        account = self._by_id[account_id]
        # Reversing a deposit debits the account; only plan it if the floor allows.
        if signed > 0 and self._available(account) - signed < 0:
            return None
        # Remove by swapping with the last key: O(1), and each posting is reversed at most once.
        self._reversible_keys[index] = self._reversible_keys[-1]
        self._reversible_keys.pop()
        del self._reversible[original_reference]
        self._balances[account_id] -= signed
        return PlannedReversal(
            self._reference("HR"),
            original_reference,
            self._rng.choice(REVERSAL_REASONS),
            "ops.supervisor",
            at,
        )

    def _apply(self, account_id: int, signed: Decimal, reference: str) -> None:
        self._balances[account_id] += signed
        self._reversible[reference] = (account_id, signed)
        self._reversible_keys.append(reference)
