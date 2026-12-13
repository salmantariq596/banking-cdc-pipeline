"""Pipeline exporter: text format, connector states, data quality reading, failing sources."""

from __future__ import annotations

import json
import time
from pathlib import Path
from typing import Any

import psycopg
import pytest

from banking_cdc.monitoring import exporter


def test_render_groups_metrics_and_escapes_labels() -> None:
    text = exporter.render(
        [
            ("m", {"table": 'a"b'}, 1.0),
            ("m", {"table": "c"}, 2.0),
            ("n", {}, 3.0),
        ],
        {"m": "help m"},
        {},
    )
    assert text.count("# TYPE m gauge") == 1
    assert 'm{table="a\\"b"} 1.0' in text
    assert "n 3.0" in text
    assert text.endswith("\n")


def test_connector_samples_flag_only_running_as_up() -> None:
    running = {
        name: v
        for name, labels, v in exporter.connector_samples("RUNNING")
        if not labels.get("state")
    }
    assert running["cdc_connector_up"] == 1.0
    down = exporter.connector_samples("UNREACHABLE")
    assert ("cdc_connector_up", {"connector": exporter.CONNECTOR}, 0.0) in down
    states = {labels["state"]: v for name, labels, v in down if name == "cdc_connector_state"}
    assert states["UNREACHABLE"] == 1.0
    assert sum(states.values()) == 1.0


def test_quality_samples_use_the_newest_day(tmp_path: Path) -> None:
    for day, pct in (("2026-12-01", 50.0), ("2026-12-02", 89.5)):
        folder = tmp_path / f"event_date={day}"
        folder.mkdir()
        report = {
            "tables": {
                "TRANSACTIONS": {"acceptance_pct": pct, "rejected_by_rule": {"amount_zero": 3}}
            }
        }
        (folder / "dq.json").write_text(json.dumps(report), encoding="utf-8")
    samples = exporter.quality_samples(tmp_path)
    rates = [v for name, _, v in samples if name == "data_quality_acceptance_rate"]
    assert rates == [89.5]
    assert (
        "data_quality_rejected_rows",
        {"table": "TRANSACTIONS", "event_date": "2026-12-02", "rule": "amount_zero"},
        3.0,
    ) in samples


def test_a_newest_day_without_a_verdict_is_a_source_failure(tmp_path: Path) -> None:
    done = tmp_path / "event_date=2026-12-01"
    done.mkdir()
    (done / "dq.json").write_text(json.dumps({"tables": {}}), encoding="utf-8")
    (tmp_path / "event_date=2026-12-02").mkdir()  # rerun removed its verdict, then failed
    with pytest.raises(ValueError, match="no quality verdict"):
        exporter.quality_samples(tmp_path)


def test_quality_report_age_is_exposed(tmp_path: Path) -> None:
    folder = tmp_path / "event_date=2026-12-01"
    folder.mkdir()
    (folder / "dq.json").write_text(json.dumps({"tables": {}}), encoding="utf-8")
    ages = [
        v
        for name, _, v in exporter.quality_samples(tmp_path)
        if name == "data_quality_report_age_seconds"
    ]
    assert len(ages) == 1
    assert ("data_quality_reports_present", {}, 1.0) in exporter.quality_samples(tmp_path)
    assert 0 <= ages[0] < 60


def test_report_age_follows_the_latest_write_not_the_newest_date(tmp_path: Path) -> None:
    import os

    newer_date = tmp_path / "event_date=2026-12-10"
    backfilled = tmp_path / "event_date=2026-12-08"
    for folder in (newer_date, backfilled):
        folder.mkdir()
        (folder / "dq.json").write_text(json.dumps({"tables": {}}), encoding="utf-8")
    three_days_ago = time.time() - 3 * 86400
    os.utime(newer_date / "dq.json", (three_days_ago, three_days_ago))
    ages = [
        v
        for name, _, v in exporter.quality_samples(tmp_path)
        if name == "data_quality_report_age_seconds"
    ]
    assert ages[0] < 60


def test_a_report_removed_during_the_scan_is_ignored(tmp_path: Path) -> None:
    gone = tmp_path / "event_date=2026-12-08" / "dq.json"
    assert exporter._mtime(gone) == 0.0


def test_no_verdict_at_all_is_reported_as_absent(tmp_path: Path) -> None:
    assert exporter.quality_samples(tmp_path) == [("data_quality_reports_present", {}, 0.0)]


class FakeConnection:
    def __init__(self, rows: list[tuple[Any, ...]], failing: int) -> None:
        self.rows, self.failing = rows, failing

    def execute(self, sql: str) -> FakeConnection:
        self.last = sql
        return self

    def fetchall(self) -> list[tuple[Any, ...]]:
        return self.rows

    def fetchone(self) -> tuple[int]:
        return (self.failing,)


def test_reconciliation_samples() -> None:
    samples = exporter.reconciliation_samples(
        FakeConnection([(2, "TRANSACTIONS", 0.5), (3, "ACCOUNTS", None)], 1)
    )
    assert ("reconciliation_diff_pct", {"layer": "2", "table": "TRANSACTIONS"}, 0.5) in samples
    assert ("reconciliation_diff_pct", {"layer": "3", "table": "ACCOUNTS"}, 0.0) in samples
    assert ("reconciliation_checks_failing", {}, 1.0) in samples


def test_collect_reports_an_unreadable_source(tmp_path: Path, monkeypatch: Any) -> None:
    monkeypatch.setattr(exporter, "fetch_connector_state", lambda url: "RUNNING")

    def broken() -> Any:
        raise psycopg.OperationalError("down")

    samples = exporter.collect("http://x", tmp_path, broken)
    up = {labels["source"]: v for name, labels, v in samples if name == "pipeline_source_up"}
    assert up == {"quality": 1.0, "reconciliation": 0.0}


def test_connector_state_rejects_non_http_url() -> None:
    try:
        exporter.fetch_connector_state("file:///etc/passwd")
    except ValueError:
        return
    raise AssertionError("expected ValueError")
