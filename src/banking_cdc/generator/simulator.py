"""Continuous banking activity at a target rate (transactions per second).

Each worker thread owns its gateway (connection) and random generator. A shared token bucket
paces the total rate. Business rejections (for example insufficient funds) are expected and
counted; infrastructure errors are retried with the *same* idempotency reference, which is safe
because the procedures treat a repeated reference as a replay.
"""

from __future__ import annotations

import contextlib
import logging
import random
import threading
import time
from collections import Counter, deque
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime

from faker import Faker

from banking_cdc.generator import identifiers, profiles
from banking_cdc.generator.gateway import BankingGateway
from banking_cdc.generator.history import SIMULATOR_MIX, Mix, choose_channel, lognormal_amount
from banking_cdc.generator.model import (
    AccountRef,
    BankingError,
    PostingKind,
    PostTransaction,
    PostTransfer,
    ReverseTransaction,
    UpdateContact,
)

logger = logging.getLogger(__name__)

Operation = PostTransaction | PostTransfer | ReverseTransaction | UpdateContact


class TokenBucket:
    """Thread-safe token bucket. ``capacity`` bounds bursts; refill is continuous."""

    def __init__(
        self,
        rate: float,
        capacity: float | None = None,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        if rate <= 0:
            raise ValueError("rate must be positive")
        self._rate = rate
        self._capacity = capacity if capacity is not None else max(1.0, rate / 10)
        self._tokens = self._capacity
        self._clock = clock
        self._last = clock()
        self._lock = threading.Lock()

    def try_acquire(self) -> float:
        """Take a token if one is available. Returns 0.0 on success, else seconds to wait."""
        with self._lock:
            now = self._clock()
            self._tokens = min(self._capacity, self._tokens + (now - self._last) * self._rate)
            self._last = now
            if self._tokens >= 1:
                self._tokens -= 1
                return 0.0
            return (1 - self._tokens) / self._rate

    def acquire(self, stop: threading.Event) -> bool:
        """Block until a token is available or ``stop`` is set. Returns False when stopped."""
        while not stop.is_set():
            wait = self.try_acquire()
            if wait == 0.0:
                return True
            stop.wait(wait)
        return False


@dataclass(frozen=True, slots=True)
class SimulatorConfig:
    tps: float = 100.0
    duration_seconds: float | None = 60.0  # None = run until stopped
    workers: int = 8
    seed: int = 42
    mix: Mix = SIMULATOR_MIX
    contact_update_ratio: float = 0.02
    max_retries: int = 3
    run_id: str = field(default_factory=lambda: datetime.now(tz=UTC).strftime("%Y%m%dT%H%M%S"))

    def __post_init__(self) -> None:
        if self.tps <= 0 or self.workers <= 0:
            raise ValueError("tps and workers must be positive")
        if not 0 <= self.contact_update_ratio < 1:
            raise ValueError("contact_update_ratio must be in [0, 1)")


@dataclass(slots=True)
class SimulationStats:
    succeeded: Counter[str] = field(default_factory=Counter)
    rejected: Counter[int] = field(default_factory=Counter)
    infrastructure_errors: int = 0
    elapsed_seconds: float = 0.0
    _latencies_ms: list[float] = field(default_factory=list)
    _lock: threading.Lock = field(default_factory=threading.Lock)

    def record_success(self, kind: str, latency_ms: float) -> None:
        with self._lock:
            self.succeeded[kind] += 1
            if len(self._latencies_ms) < 100_000:
                self._latencies_ms.append(latency_ms)

    def record_rejection(self, code: int) -> None:
        with self._lock:
            self.rejected[code] += 1

    def record_infrastructure_error(self) -> None:
        with self._lock:
            self.infrastructure_errors += 1

    @property
    def total_succeeded(self) -> int:
        return sum(self.succeeded.values())

    @property
    def achieved_tps(self) -> float:
        return self.total_succeeded / self.elapsed_seconds if self.elapsed_seconds else 0.0

    def latency_percentile(self, pct: float) -> float:
        with self._lock:
            if not self._latencies_ms:
                return 0.0
            ordered = sorted(self._latencies_ms)
        return ordered[min(len(ordered) - 1, int(len(ordered) * pct / 100))]


class Simulator:
    """Drives ``config.tps`` operations per second through ``gateway_factory()`` gateways."""

    def __init__(
        self, gateway_factory: Callable[[], BankingGateway], config: SimulatorConfig
    ) -> None:
        self._factory = gateway_factory
        self._config = config
        self._stats = SimulationStats()

    def run(self, stop: threading.Event | None = None) -> SimulationStats:
        stop = stop or threading.Event()
        bootstrap = self._factory()
        try:
            accounts = bootstrap.list_accounts()
            customer_ids = bootstrap.list_customer_ids()
        finally:
            bootstrap.close()
        if len(accounts) < 2:
            raise RuntimeError("Need at least two active accounts; run banking-seed first.")

        by_currency: dict[str, list[AccountRef]] = {}
        for account in accounts:
            by_currency.setdefault(account.currency, []).append(account)

        bucket = TokenBucket(self._config.tps)
        started = time.monotonic()
        if self._config.duration_seconds is not None:
            timer = threading.Timer(self._config.duration_seconds, stop.set)
            timer.daemon = True
            timer.start()

        threads = [
            threading.Thread(
                target=self._worker,
                args=(index, stop, bucket, accounts, by_currency, customer_ids),
                name=f"simulator-{index}",
                daemon=True,
            )
            for index in range(self._config.workers)
        ]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        stop.set()
        self._stats.elapsed_seconds = round(time.monotonic() - started, 3)
        return self._stats

    # --- worker ------------------------------------------------------------------------------

    def _worker(
        self,
        index: int,
        stop: threading.Event,
        bucket: TokenBucket,
        accounts: list[AccountRef],
        by_currency: dict[str, list[AccountRef]],
        customer_ids: list[int],
    ) -> None:
        rng = random.Random(self._config.seed * 1_000 + index)
        faker = profiles.make_faker(self._config.seed * 1_000 + index)
        recent: deque[int] = deque(maxlen=1_000)  # reversal candidates posted by this worker
        sequence = 0
        gateway: BankingGateway | None = None
        try:
            while bucket.acquire(stop):
                sequence += 1
                op = self._next_operation(
                    index, sequence, rng, faker, accounts, by_currency, customer_ids, recent
                )
                gateway = self._execute_with_retry(gateway, op, recent, stop)
        finally:
            if gateway is not None:
                gateway.close()

    def _execute_with_retry(
        self,
        gateway: BankingGateway | None,
        op: Operation,
        recent: deque[int],
        stop: threading.Event,
    ) -> BankingGateway | None:
        for attempt in range(self._config.max_retries + 1):
            try:
                if gateway is None:
                    gateway = self._factory()
                started = time.perf_counter()
                kind = self._apply(gateway, op, recent)
                self._stats.record_success(kind, (time.perf_counter() - started) * 1_000)
                return gateway
            except BankingError as exc:
                self._stats.record_rejection(exc.code)
                return gateway
            except Exception:  # connection drops, timeouts: retry the same reference
                self._stats.record_infrastructure_error()
                logger.warning(
                    "operation failed; reconnecting", extra={"attempt": attempt + 1}, exc_info=True
                )
                if gateway is not None:
                    with contextlib.suppress(Exception):  # the connection is already broken
                        gateway.close()
                gateway = None
                if stop.wait(min(2.0, 0.1 * 2**attempt)):
                    return None
        return gateway

    @staticmethod
    def _apply(gateway: BankingGateway, op: Operation, recent: deque[int]) -> str:
        if isinstance(op, PostTransaction):
            result = gateway.post_transaction(op)
            recent.append(result.transaction_id)
            return op.kind.value.lower()
        if isinstance(op, PostTransfer):
            transfer = gateway.post_transfer(op)
            if transfer.debit_transaction_id is not None:
                recent.append(transfer.debit_transaction_id)
            return "transfer"
        if isinstance(op, ReverseTransaction):
            gateway.reverse_transaction(op)
            return "reversal"
        gateway.update_contact(op)
        return "contact_update"

    def _next_operation(
        self,
        worker: int,
        sequence: int,
        rng: random.Random,
        faker: Faker,
        accounts: list[AccountRef],
        by_currency: dict[str, list[AccountRef]],
        customer_ids: list[int],
        recent: deque[int],
    ) -> Operation:
        reference = identifiers.reference(f"SIM{worker:02d}", self._config.run_id, sequence)
        if customer_ids and rng.random() < self._config.contact_update_ratio:
            return profiles.random_contact_update(rng.choice(customer_ids), rng, faker)

        kind = self._config.mix.choose(rng)
        if kind == "reversal" and recent:
            original = recent.popleft()  # each candidate is offered once
            return ReverseTransaction(
                reference, original, "Customer dispute upheld", "ops.supervisor"
            )
        if kind == "transfer":
            source = rng.choice(accounts)
            peers = by_currency[source.currency]
            target = rng.choice(peers)
            if target.account_id != source.account_id:
                amount = lognormal_amount(rng, 4.0, 1.0, source.currency)
                return PostTransfer(
                    reference,
                    source.account_id,
                    target.account_id,
                    amount,
                    choose_channel(rng),
                    "Transfer",
                )
        account = rng.choice(accounts)
        if kind == "withdrawal":
            amount = lognormal_amount(rng, 3.5, 1.0, account.currency)
            return PostTransaction(
                reference,
                account.account_id,
                PostingKind.WITHDRAWAL,
                amount,
                choose_channel(rng),
                "Withdrawal",
            )
        amount = lognormal_amount(rng, 4.5, 1.0, account.currency)
        return PostTransaction(
            reference,
            account.account_id,
            PostingKind.DEPOSIT,
            amount,
            choose_channel(rng),
            "Deposit",
        )
