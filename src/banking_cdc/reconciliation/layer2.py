"""Layer 2: every Kafka record of a date is in Bronze (R-10, ADR-0016).

Both sides are sets of offsets for one topic partition, so a gap is reported as the exact missing
range, and a duplicated Bronze row cannot hide a lost one.
"""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass

from banking_cdc.reconciliation.checks import FAIL, INCOMPLETE, PASS

MAX_RANGES = 20  # enough to start investigating; the count says how much is missing


@dataclass(frozen=True, slots=True)
class PartitionResult:
    kafka_count: int
    bronze_count: int
    missing_count: int
    unexpected_count: int
    duplicate_count: int
    missing_ranges: tuple[str, ...]

    @property
    def diff_count(self) -> int:
        return self.missing_count + self.unexpected_count


def ranges(offsets: Iterable[int]) -> tuple[str, ...]:
    """Offsets as sorted ``first-last`` runs, at most ``MAX_RANGES`` of them."""
    runs: list[list[int]] = []
    for offset in sorted(offsets):
        if runs and offset == runs[-1][1] + 1:
            runs[-1][1] = offset
        else:
            runs.append([offset, offset])
    return tuple(f"{first}-{last}" for first, last in runs[:MAX_RANGES])


def compare_partition(kafka: Iterable[int], bronze: Iterable[int]) -> PartitionResult:
    sent = set(kafka)
    rows = list(bronze)
    landed = set(rows)
    missing = sent - landed
    return PartitionResult(
        kafka_count=len(sent),
        bronze_count=len(landed),
        missing_count=len(missing),
        unexpected_count=len(landed - sent),
        duplicate_count=len(rows) - len(landed),
        missing_ranges=ranges(missing),
    )


def partition_status(result: PartitionResult, *, window_complete: bool) -> str:
    """``window_complete`` is false for an open date or one older than topic retention."""
    if not window_complete:
        return INCOMPLETE
    return PASS if result.diff_count == 0 else FAIL
