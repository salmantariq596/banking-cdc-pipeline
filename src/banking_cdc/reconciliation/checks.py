"""What every reconciliation layer reports (Task 20)."""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from datetime import date
from decimal import Decimal
from typing import Any

PASS, FAIL, INCOMPLETE = "PASS", "FAIL", "INCOMPLETE"


@dataclass(frozen=True, slots=True)
class Check:
    """The outcome for one table (or topic partition) on one date."""

    layer: int
    name: str
    check_date: date
    status: str
    diff_pct: Decimal
    details: Mapping[str, Any] = field(default_factory=dict)


def unchecked(layer: int, day: date, error: Exception) -> Check:
    """The result of a run that could not read its inputs. Only the error type is kept."""
    details = {"error": type(error).__name__}
    return Check(layer, "collection", day, INCOMPLETE, Decimal(0), details)


def collected(layer: int, day: date) -> Check:
    """Each run that could read its inputs says so, replacing an earlier ``unchecked`` result."""
    return Check(layer, "collection", day, PASS, Decimal(0))


def percentage(difference: int, total: int) -> Decimal:
    """``difference`` as a percentage of ``total``; any difference against nothing is 100."""
    if difference == 0:
        return Decimal(0)
    if total == 0:
        return Decimal(100)
    return min(Decimal(difference) * 100 / total, Decimal("99999999")).quantize(Decimal("0.0001"))


def overall(checks: Iterable[Check]) -> str:
    """FAIL beats INCOMPLETE beats PASS. No checks at all proves nothing."""
    statuses = {check.status for check in checks}
    if FAIL in statuses:
        return FAIL
    if INCOMPLETE in statuses or not statuses:
        return INCOMPLETE
    return PASS
