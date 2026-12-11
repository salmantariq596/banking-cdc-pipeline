"""Alert rules, metric inserts and the fraud report, with no services."""

from __future__ import annotations

from collections.abc import Iterator
from datetime import date
from pathlib import Path
from typing import Any

import pytest

from banking_cdc.fraud.report import write_report
from banking_cdc.monitoring import collect


def status(connector: str, *tasks: str) -> dict[str, Any]:
    return {"connector": {"state": connector}, "tasks": [{"state": t} for t in tasks]}


@pytest.mark.parametrize(
    ("payload", "expected"),
    [
        (status("RUNNING", "RUNNING"), "RUNNING"),
        (status("RUNNING", "FAILED"), "FAILED"),
        (status("PAUSED", "RUNNING"), "PAUSED"),
        (status("RUNNING"), "NO_TASKS"),
    ],
)
def test_a_connector_is_running_only_with_every_task_running(
    payload: dict[str, Any], expected: str
) -> None:
    assert collect.connector_state(payload) == expected


def test_problems_above_the_lag_limit_and_for_a_stopped_connector() -> None:
    lags = [collect.Lag("g", "t", 0, 10_000), collect.Lag("g", "t", 1, 10_001)]
    assert collect.problems(lags, "RUNNING") == ["lag 10001 on t[1] for g"]
    assert len(collect.problems([], "FAILED")) == 1
    assert collect.problems([], "RUNNING", groups=["g"]) == ["group g has no committed offsets"]


def test_an_unreachable_connector_is_not_healthy() -> None:
    assert collect.read_connector("http://127.0.0.1:1") == "UNREACHABLE"
    with pytest.raises(ValueError, match="http"):
        collect.read_connector("file:///etc/passwd")


def test_store_writes_every_sample() -> None:
    rows: list[Any] = []

    class Connection:
        def cursor(self) -> Connection:
            return self

        def executemany(self, _: str, values: list[Any]) -> None:
            rows.extend(values)

        def execute(self, _: str, values: Any) -> None:
            rows.append(values)

    collect.store(Connection(), [collect.Lag("g", "t", 0, 3)], "RUNNING")
    assert rows == [("g", "t", 0, 3), (collect.CONNECTOR, "RUNNING")]


def test_report_has_a_header_and_is_replaced_on_rerun(tmp_path: Path) -> None:
    day = date(2026, 12, 7)
    write_report([(1, 75, "MEDIUM", "a,b")], tmp_path, day)
    target = write_report([(2, 50, "LOW", "c")], tmp_path, day)
    assert target.read_text(encoding="utf-8").splitlines() == [
        "account_id,risk_score,confidence_level,detected_patterns",
        "2,50,LOW,c",
    ]


def test_a_date_is_ready_only_when_every_layer_passed_after_the_refresh() -> None:
    from datetime import UTC, datetime, timedelta

    from banking_cdc.monitoring import ready

    t0 = datetime(2026, 12, 7, tzinfo=UTC)
    good = {layer: ("PASS", t0 + timedelta(hours=2)) for layer in ready.LAYERS}
    assert ready.missing(good) == []
    assert ready.missing({}) == list(ready.LAYERS)
    assert ready.missing({**good, "layer3": ("FAIL", t0)}) == ["layer3"]
    # a refresh that started after the passing runs makes them stale
    stale = {**good, "refresh_start": ("INCOMPLETE", t0 + timedelta(hours=3))}
    assert ready.missing(stale) == list(ready.LAYERS)


def test_a_failed_report_leaves_no_partial_file(tmp_path: Path) -> None:
    def rows() -> Iterator[tuple[str, ...]]:
        yield ("a", "1")
        raise OSError("disk full")

    with pytest.raises(OSError, match="disk full"):
        write_report(rows(), tmp_path, date(2026, 12, 7))
    assert list(tmp_path.iterdir()) == []
