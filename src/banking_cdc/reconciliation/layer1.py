"""Layer 1 reconciliation: every committed source change reached Kafka (R-9, ADR-0006).

Pure comparison logic. A change is identified by its commit LSN, change LSN, operation and primary
key, so the CDC change tables and the Debezium topics can be matched one to one.
"""

from __future__ import annotations

import hashlib
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from datetime import UTC, date, datetime, time, timedelta
from decimal import Decimal
from typing import Any

TOPIC_RETENTION = timedelta(days=7)  # R-3.2, ADR-0005

# table -> (primary key column, carries amount and currency)
TABLES: Mapping[str, tuple[str, bool]] = {
    "CUSTOMERS": ("customer_id", False),
    "ACCOUNTS": ("account_id", False),
    "TRANSACTIONS": ("transaction_id", True),
    "TRANSFERS": ("transfer_id", True),
    "REVERSALS": ("reversal_id", False),
}


@dataclass(frozen=True, slots=True)
class Change:
    """One insert, update or delete as seen by either side."""

    commit_lsn: str
    change_lsn: str
    op: str
    key: int
    amount: Decimal | None = None
    currency: str | None = None

    @property
    def identity(self) -> tuple[str, str, str, int]:
        return (self.commit_lsn, self.change_lsn, self.op, self.key)


@dataclass(frozen=True, slots=True)
class Result:
    source_count: int
    cdc_count: int
    missing_count: int
    unexpected_count: int
    mismatched_count: int
    duplicate_count: int
    source_hash: str
    cdc_hash: str
    source_totals: dict[str, str]
    cdc_totals: dict[str, str]

    @property
    def diff_count(self) -> int:
        return self.missing_count + self.unexpected_count + self.mismatched_count

    @property
    def diff_pct(self) -> Decimal:
        if self.diff_count == 0:
            return Decimal(0)
        if self.source_count == 0:
            return Decimal(100)
        return (Decimal(self.diff_count) * 100 / self.source_count).quantize(Decimal("0.0001"))


def window(day: date, until: datetime | None = None) -> tuple[datetime, datetime]:
    """UTC commit-time window ``[start, end)`` for one business date, optionally cut short."""
    start = datetime.combine(day, time(), tzinfo=UTC)
    end = start + timedelta(days=1)
    if until is None:
        return start, end
    if until.tzinfo is None:
        raise ValueError("--until needs a UTC offset, for example 2026-12-07T14:00:00+00:00")
    if not start < until <= end:
        raise ValueError("--until must fall inside the requested date")
    return start, until.astimezone(UTC)


def source_covers(
    start: datetime,
    end: datetime,
    *,
    first: datetime | None,
    last: datetime | None,
    now: datetime,
) -> bool:
    """Whether both sides can still show every change in ``[start, end)``.

    ``first`` and ``last`` bound what CDC capture has recorded. Without ``last >= end`` a
    stopped capture job would leave both sides empty and equal. ``now`` is only used for
    topic retention, which runs on the wall clock.
    """
    if first is None or last is None:
        return False
    return first <= start and last >= end and start >= now - TOPIC_RETENTION


def change_from_event(table: str, event: Mapping[str, Any]) -> Change | None:
    """A Debezium envelope as a ``Change``; None for snapshot reads, which have no source change."""
    if event["op"] not in {"c", "u", "d"}:
        return None
    key_column, has_money = TABLES[table]
    row = event["before"] if event["op"] == "d" else event["after"]
    source = event["source"]
    return Change(
        commit_lsn=source["commit_lsn"].replace(":", "").lower(),
        change_lsn=source["change_lsn"].replace(":", "").lower(),
        op=event["op"],
        key=row[key_column],
        amount=row["amount"] if has_money else None,
        currency=row["currency"] if has_money else None,
    )


def _hash_total(changes: Iterable[Change]) -> str:
    digest = hashlib.sha256()
    for change in sorted(changes, key=lambda c: c.identity):
        amount = "" if change.amount is None else f"{change.amount:.4f}"
        line = "|".join((*map(str, change.identity), amount, change.currency or ""))
        digest.update(line.encode("utf-8") + b"\n")
    return digest.hexdigest()


def _totals(changes: Iterable[Change]) -> dict[str, str]:
    totals: dict[str, Decimal] = {}
    for change in changes:
        if change.amount is not None and change.currency is not None:
            totals[change.currency] = totals.get(change.currency, Decimal(0)) + change.amount
    return {currency: f"{total:.4f}" for currency, total in sorted(totals.items())}


def compare(source: Iterable[Change], cdc: Iterable[Change]) -> Result:
    """Match changes by identity. Redelivered Kafka events are counted, then ignored.

    Delivery is at least once, so an exact redelivery is expected. A redelivery whose amount or
    currency differs from the source counts as a mismatch.
    """
    expected = {change.identity: change for change in source}
    received: dict[tuple[str, str, str, int], Change] = {}
    mismatched: set[tuple[str, str, str, int]] = set()
    duplicates = 0
    for change in cdc:
        identity = change.identity
        if identity in received:
            duplicates += 1
        received.setdefault(identity, change)
        if identity in expected and change != expected[identity]:
            mismatched.add(identity)
            received[identity] = change
    return Result(
        source_count=len(expected),
        cdc_count=len(received),
        missing_count=len(expected.keys() - received.keys()),
        unexpected_count=len(received.keys() - expected.keys()),
        mismatched_count=len(mismatched),
        duplicate_count=duplicates,
        source_hash=_hash_total(expected.values()),
        cdc_hash=_hash_total(received.values()),
        source_totals=_totals(expected.values()),
        cdc_totals=_totals(received.values()),
    )


def status(result: Result, *, source_complete: bool) -> str:
    """Any unexplained difference fails (AGENTS.md rule 10).

    ``INCOMPLETE`` means a side does not cover the whole window (see ``source_covers``), so
    matching counts would prove nothing.
    """
    if not source_complete:
        return "INCOMPLETE"
    return "PASS" if result.diff_count == 0 else "FAIL"
