from __future__ import annotations

from dataclasses import replace
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal

import pytest
from hypothesis import given
from hypothesis import strategies as st

from banking_cdc.reconciliation.layer1 import (
    Change,
    change_from_event,
    compare,
    source_covers,
    status,
    window,
)


def change(key: int, amount: str = "10.0000", currency: str = "AED") -> Change:
    return Change("0a", f"{key:04x}", "c", key, Decimal(amount), currency)


@given(st.lists(st.integers(min_value=1, max_value=10_000), unique=True))
def test_identical_sides_pass_in_any_order(keys: list[int]) -> None:
    changes = [change(k) for k in keys]
    result = compare(changes, reversed(changes))
    assert status(result, source_complete=True) == "PASS"
    assert result.source_hash == result.cdc_hash
    assert result.source_totals == result.cdc_totals


def test_a_lost_event_fails_even_below_the_alert_percentage() -> None:
    source = [change(k) for k in range(1, 2001)]
    result = compare(source, source[1:])
    assert (result.missing_count, result.diff_pct) == (1, Decimal("0.0500"))
    assert status(result, source_complete=True) == "FAIL"


def test_unexpected_and_altered_events_fail() -> None:
    result = compare([change(1)], [change(1, amount="10.0001"), change(2)])
    assert (result.mismatched_count, result.unexpected_count, result.missing_count) == (1, 1, 0)
    assert result.source_hash != result.cdc_hash


def test_exact_redelivery_is_counted_but_does_not_fail() -> None:
    result = compare([change(1)], [change(1), change(1)])
    assert (result.duplicate_count, result.diff_count, result.cdc_count) == (1, 0, 1)


@pytest.mark.parametrize("altered_first", [True, False])
def test_altered_redelivery_fails_in_either_order(altered_first: bool) -> None:
    good, bad = change(1), replace(change(1), currency="USD")
    result = compare([good], [bad, good] if altered_first else [good, bad])
    assert result.mismatched_count == 1


def test_totals_are_exact_and_per_currency() -> None:
    changes = [change(1, "0.1000"), change(2, "0.2000"), change(3, "-5.0000", "USD")]
    assert compare(changes, changes).source_totals == {"AED": "0.3000", "USD": "-5.0000"}


def test_nothing_to_compare_is_not_a_pass_when_the_source_is_incomplete() -> None:
    assert status(compare([], []), source_complete=False) == "INCOMPLETE"


def test_events_with_no_source_rows_are_a_full_difference() -> None:
    assert compare([], [change(1)]).diff_pct == Decimal(100)


def test_debezium_envelope_matches_the_change_table_row() -> None:
    event = {
        "op": "d",
        "before": {"transaction_id": 7, "amount": Decimal("1.0000"), "currency": "AED"},
        "after": None,
        "source": {"commit_lsn": "0000002A:00000758:0003", "change_lsn": "0000002A:00000758:0002"},
    }
    assert change_from_event("TRANSACTIONS", event) == Change(
        "0000002a000007580003", "0000002a000007580002", "d", 7, Decimal("1.0000"), "AED"
    )
    assert change_from_event("TRANSACTIONS", {"op": "r"}) is None


def test_window_covers_the_utc_date_and_can_be_cut_short() -> None:
    day = date(2026, 12, 7)
    assert window(day) == (datetime(2026, 12, 7, tzinfo=UTC), datetime(2026, 12, 8, tzinfo=UTC))
    until = datetime(2026, 12, 7, 12, tzinfo=UTC)
    assert window(day, until)[1] == until


@pytest.mark.parametrize(
    "until",
    [datetime(2026, 12, 7, 12), datetime(2026, 12, 9, tzinfo=UTC)],  # noqa: DTZ001
)  # naive, and outside the date
def test_window_rejects_a_bad_cut_off(until: datetime) -> None:
    with pytest.raises(ValueError, match="--until"):
        window(date(2026, 12, 7), until)


def test_cut_off_with_another_offset_is_converted_to_utc() -> None:
    until = datetime.fromisoformat("2026-12-07T15:00:00+04:00")
    end = window(date(2026, 12, 7), until)[1]
    assert (end.hour, end.utcoffset()) == (11, timedelta(0))


@pytest.mark.parametrize(
    ("first_day", "last_day", "now_day", "covered"),
    [
        (1, 9, 9, True),
        (1, 7, 9, False),  # capture has not reached the end of the window
        (8, 9, 9, False),  # CDC enabled or cleaned up after the window began
        (1, 20, 20, False),  # Kafka has expired the events
    ],
)
def test_a_window_is_reconciled_only_when_both_sides_cover_it(
    first_day: int, last_day: int, now_day: int, covered: bool
) -> None:
    def at(day: int) -> datetime:
        return datetime(2026, 12, day, tzinfo=UTC)

    start, end = window(date(2026, 12, 7))
    result = source_covers(start, end, first=at(first_day), last=at(last_day), now=at(now_day))
    assert result is covered
    assert not source_covers(start, end, first=None, last=None, now=at(now_day))
