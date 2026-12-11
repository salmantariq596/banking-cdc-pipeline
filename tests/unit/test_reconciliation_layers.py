"""Layers 2 to 4, the audit trail and alerting, with no services."""

from __future__ import annotations

import json
from datetime import UTC, date, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any
from uuid import UUID

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from hypothesis import given
from hypothesis import strategies as st

from banking_cdc.reconciliation import lake, layer2, layer3, rec_alerting
from banking_cdc.reconciliation.audit import record_run
from banking_cdc.reconciliation.checks import (
    FAIL,
    INCOMPLETE,
    PASS,
    Check,
    overall,
    percentage,
)

DAY = date(2026, 12, 7)
offsets = st.sets(st.integers(min_value=0, max_value=200))


def check(status: str, diff_pct: str = "0") -> Check:
    return Check(3, "ACCOUNTS", DAY, status, Decimal(diff_pct), {"bronze": 1})


@given(sent=offsets, lost=offsets)
def test_layer2_counts_exactly_the_lost_offsets(sent: set[int], lost: set[int]) -> None:
    result = layer2.compare_partition(sent, sent - lost)
    assert result.missing_count == len(sent & lost)
    status = layer2.partition_status(result, window_complete=True)
    assert status == (FAIL if sent & lost else PASS)


def test_layer2_names_the_missing_ranges_and_ignores_repeats_in_the_count() -> None:
    result = layer2.compare_partition(range(10), [0, 1, 1, 4, 5, 9, 12])
    assert result.missing_ranges == ("2-3", "6-8")
    assert (result.missing_count, result.unexpected_count, result.duplicate_count) == (5, 1, 1)
    assert layer2.partition_status(result, window_complete=False) == INCOMPLETE


MONEY = {1: (Decimal("10.0000"), "USD"), 2: (Decimal("-4.0000"), "USD")}


def test_layer3_passes_when_every_event_is_accounted_for() -> None:
    counts = layer3.LayerCounts(bronze=4, silver=4, clean=2, quarantine=1, duplicates=1)
    result = layer3.compare_table(counts, MONEY, MONEY)
    assert layer3.table_status(result) == PASS
    assert result.clean_totals == result.staging_totals == {"USD": "6.0000"}
    assert result.acceptance_rate == Decimal("66.6667")


@pytest.mark.parametrize(
    ("counts", "staging"),
    [
        ((5, 4, 4, 0, 0), MONEY),  # an event lost before Silver
        ((4, 4, 2, 0, 0), MONEY),  # an event lost between Silver and Clean
        ((2, 2, 2, 0, 0), {1: MONEY[1]}),  # a key missing from staging
        ((2, 2, 2, 0, 0), {**MONEY, 2: (Decimal("-4.0001"), "USD")}),  # a changed amount
    ],
)
def test_layer3_fails_on_any_difference(
    counts: tuple[int, int, int, int, int], staging: layer3.Rows
) -> None:
    result = layer3.compare_table(layer3.LayerCounts(*counts), MONEY, staging)
    assert layer3.table_status(result) == FAIL
    assert result.diff_count > 0


def test_layer3_is_incomplete_when_a_stage_never_ran() -> None:
    counts = layer3.LayerCounts(bronze=3, silver=None, clean=None, quarantine=None, duplicates=None)
    assert layer3.table_status(layer3.compare_table(counts, {}, {})) == INCOMPLETE


def test_percentage_and_overall() -> None:
    assert percentage(0, 0) == 0
    assert percentage(1, 0) == 100
    assert percentage(1, 3) == Decimal("33.3333")
    assert overall([]) == INCOMPLETE
    assert overall([check(PASS), check(INCOMPLETE)]) == INCOMPLETE
    assert overall([check(INCOMPLETE), check(FAIL)]) == FAIL
    assert overall([check(PASS)]) == PASS


def write(folder: Path, columns: dict[str, Any]) -> None:
    folder.mkdir(parents=True)
    pq.write_table(pa.table(columns), folder / "part-0.parquet")


def test_lake_readers(tmp_path: Path) -> None:
    day = DAY.isoformat()
    bronze = tmp_path / "bronze"
    write(
        bronze / "table_name=ACCOUNTS" / f"event_date={day}",
        {"partition": [0, 0, 0, 1], "offset": [5, 6, 6, 1], "value": ["a", None, None, "b"]},
    )
    assert lake.bronze_offsets(bronze, "ACCOUNTS", day) == {0: [5, 6, 6], 1: [1]}
    assert lake.bronze_event_count(bronze, "ACCOUNTS", day) == 2
    assert lake.bronze_event_count(bronze, "REVERSALS", day) == 0
    assert lake.row_count(tmp_path / "silver", "ACCOUNTS", day) is None
    assert lake.removed_duplicates(tmp_path / "dq", "ACCOUNTS", day) is None

    report = tmp_path / "dq" / f"event_date={day}" / "dq.json"
    report.parent.mkdir(parents=True)
    report.write_text(json.dumps({"tables": {"ACCOUNTS": {"duplicates_removed": 3}}}))
    assert lake.removed_duplicates(tmp_path / "dq", "ACCOUNTS", day) == 3

    clean = tmp_path / "clean"
    write(
        clean / "TRANSFERS" / f"event_date={day}",
        {
            "transfer_id": [1, 1],
            "source_commit_lsn": ["02", "01"],
            "source_change_lsn": [None, "01"],
            "amount": pa.array([Decimal("7.0000"), Decimal("1.0000")], pa.decimal128(19, 4)),
            "currency": ["USD", "USD"],
        },
    )
    newest = lake.clean_rows(clean, "TRANSFERS", day, "transfer_id", has_money=True)
    assert newest == {1: (Decimal("7.0000"), "USD")}
    assert lake.row_count(clean, "TRANSFERS", day) == 2
    assert lake.clean_rows(clean, "ACCOUNTS", day, "account_id", has_money=False) == {}


def test_severity_follows_the_thresholds() -> None:
    assert rec_alerting.severity(check(PASS)) is None
    assert rec_alerting.severity(check(FAIL, "0.0001")) == "WARNING"
    assert rec_alerting.severity(check(FAIL, "5.0001")) == "CRITICAL"
    assert rec_alerting.severity(check(INCOMPLETE, "100")) == "WARNING"


def test_alert_reaches_every_handler_even_when_one_breaks() -> None:
    delivered: list[str] = []

    def broken(_: str) -> None:
        raise OSError("down")

    env = {"REC_RUNBOOK_URL": "https://example.test/runbook"}
    text = rec_alerting.alert([check(FAIL, "9")], env, [broken, delivered.append])
    assert delivered == [text]
    assert "CRITICAL reconciliation layer 3 ACCOUNTS" in text
    assert "https://example.test/runbook" in text
    assert rec_alerting.alert([check(PASS)], env, [delivered.append]) == ""
    assert len(delivered) == 1


def test_slack_needs_https_and_posts_json() -> None:
    sent: list[Any] = []
    handler = rec_alerting.slack_handler(
        "https://hooks.example.test/x", lambda request, **_: sent.append(request)
    )
    handler("hello")
    assert json.loads(sent[0].data) == {"text": "hello"}
    with pytest.raises(ValueError, match="https"):
        rec_alerting.slack_handler("http://hooks.example.test/x")


def test_email_logs_in_only_when_a_user_is_set() -> None:
    calls: list[str] = []

    class Server:
        def __init__(self, *_: Any, **__: Any) -> None: ...

        def __enter__(self) -> Server:
            return self

        def __exit__(self, *_: object) -> None: ...

        def starttls(self) -> None:
            calls.append("tls")

        def login(self, *_: str) -> None:
            calls.append("login")

        def send_message(self, mail: Any) -> None:
            calls.append(mail["To"])

    env = {"REC_SMTP_HOST": "mail", "REC_ALERT_TO": "ops@example.test"}
    rec_alerting.email_handler(env, Server)("x")  # type: ignore[arg-type]
    rec_alerting.email_handler({**env, "REC_SMTP_USER": "u"}, Server)("x")  # type: ignore[arg-type]
    assert calls == ["ops@example.test", "tls", "login", "ops@example.test"]
    assert len(rec_alerting.handlers_from_env(env)) == 1
    assert rec_alerting.handlers_from_env({}) == []


class Recorder:
    def __init__(self) -> None:
        self.calls: list[tuple[str, tuple[Any, ...]]] = []

    def execute(self, query: str, parameters: tuple[Any, ...]) -> None:
        self.calls.append((query.split()[2], parameters))


def test_a_run_records_results_and_one_exception_per_failure() -> None:
    connection = Recorder()
    now = datetime(2026, 12, 8, tzinfo=UTC)
    outcome = record_run(
        connection, UUID(int=1), "layer3", DAY, now, now, [check(PASS), check(FAIL, "9")]
    )
    assert outcome == FAIL
    assert [table for table, _ in connection.calls] == [
        "reconciliation.rec_runs",
        "reconciliation.rec_results",
        "reconciliation.rec_results",
        "reconciliation.rec_exceptions",
    ]
    assert connection.calls[-1][1][2] == "CRITICAL"
