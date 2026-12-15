"""Layer 1 reads the capture instance that covers the window (ADR-0021)."""

from __future__ import annotations

from datetime import UTC, datetime

import pytest

from banking_cdc.reconciliation.cli import capture_instance

OLD = datetime(2026, 12, 1, tzinfo=UTC)
NEW = datetime(2026, 12, 15, 13, tzinfo=UTC)


def test_a_single_instance_is_used() -> None:
    assert capture_instance([("dbo_ACCOUNTS", OLD)], datetime(2026, 12, 5, tzinfo=UTC)) == (
        "dbo_ACCOUNTS"
    )


def test_a_window_before_the_new_instance_reads_the_old_one() -> None:
    both = [("dbo_CUSTOMERS_v2", NEW), ("dbo_CUSTOMERS", OLD)]
    assert capture_instance(both, datetime(2026, 12, 15, tzinfo=UTC)) == "dbo_CUSTOMERS"


def test_a_window_after_the_new_instance_reads_the_new_one() -> None:
    both = [("dbo_CUSTOMERS", OLD), ("dbo_CUSTOMERS_v2", NEW)]
    assert capture_instance(both, datetime(2026, 12, 16, tzinfo=UTC)) == "dbo_CUSTOMERS_v2"


def test_once_the_old_instance_is_gone_the_new_one_is_read() -> None:
    only_new = [("dbo_CUSTOMERS_v2", NEW)]
    assert capture_instance(only_new, datetime(2026, 12, 10, tzinfo=UTC)) == "dbo_CUSTOMERS_v2"


def test_an_unexpected_name_or_no_instance_fails() -> None:
    with pytest.raises(RuntimeError, match="unexpected"):
        capture_instance([("dbo_X; DROP TABLE y", OLD)], NEW)
    with pytest.raises(RuntimeError, match="no CDC capture instance"):
        capture_instance([], NEW)
