"""Layer 3: what landed in Bronze reached staging, or is accounted for (R-11, ADR-0016).

Bronze events = Silver events = Clean + Quarantine + removed duplicates, and every key in Clean
exists in staging, at that version or a later one, with the same amount and currency.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from decimal import Decimal

from banking_cdc.reconciliation.checks import FAIL, INCOMPLETE, PASS

# the event order of ADR-0005: commit LSN, change LSN, serial number
Version = tuple[str, str, int]


@dataclass(frozen=True, slots=True)
class Row:
    """The latest version of one key; ``money`` is None for tables without amounts."""

    version: Version
    money: tuple[Decimal, str] | None


Rows = Mapping[int, Row]


def version_of(commit_lsn: str, change_lsn: str | None, serial_no: int | None) -> Version:
    return (commit_lsn, change_lsn or "", serial_no or 0)


@dataclass(frozen=True, slots=True)
class LayerCounts:
    """Events per stage; None means the stage has not written this date."""

    bronze: int
    silver: int | None
    clean: int | None
    quarantine: int | None
    duplicates: int | None


@dataclass(frozen=True, slots=True)
class TableResult:
    counts: LayerCounts
    staging_count: int
    missing_count: int
    mismatched_count: int
    diff_count: int
    clean_totals: dict[str, str]
    staging_totals: dict[str, str]

    @property
    def acceptance_rate(self) -> Decimal:
        accepted, rejected = self.counts.clean or 0, self.counts.quarantine or 0
        if accepted + rejected == 0:
            return Decimal(100)
        return (Decimal(accepted) * 100 / (accepted + rejected)).quantize(Decimal("0.0001"))


def _totals(rows: Rows) -> dict[str, str]:
    totals: dict[str, Decimal] = {}
    for row in rows.values():
        if row.money is not None:
            amount, currency = row.money
            totals[currency] = totals.get(currency, Decimal(0)) + amount
    return {currency: f"{total:.4f}" for currency, total in sorted(totals.items())}


def compare_table(counts: LayerCounts, clean: Rows, staging: Rows) -> TableResult:
    """``clean`` and ``staging`` are keyed by primary key."""
    missing = clean.keys() - staging.keys()
    found = clean.keys() & staging.keys()
    # older in staging means a change was never applied; newer is a later day's load
    mismatched = [
        key
        for key in found
        if staging[key].version < clean[key].version or staging[key].money != clean[key].money
    ]
    diff = len(missing) + len(mismatched)
    if counts.silver is not None:
        diff += abs(counts.bronze - counts.silver)
        if (
            counts.clean is not None
            and counts.quarantine is not None
            and counts.duplicates is not None
        ):
            diff += abs(counts.silver - counts.clean - counts.quarantine - counts.duplicates)
    return TableResult(
        counts=counts,
        staging_count=len(found),
        missing_count=len(missing),
        mismatched_count=len(mismatched),
        diff_count=diff,
        clean_totals=_totals(clean),
        staging_totals=_totals({key: staging[key] for key in found}),
    )


def table_status(result: TableResult) -> str:
    """A stage that never ran for the date makes the result INCOMPLETE, not PASS."""
    counts = result.counts
    if None in (counts.silver, counts.clean, counts.quarantine, counts.duplicates):
        return INCOMPLETE
    return PASS if result.diff_count == 0 else FAIL
