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

from banking_cdc.reconciliation import lake, layer2, layer3, layers_cli, rec_alerting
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


V1, V2 = ("01", "01", 1), ("02", "01", 1)


def money(amount: str, version: layer3.Version = V1) -> layer3.Row:
    return layer3.Row(version, (Decimal(amount), "USD"))


MONEY = {1: money("10.0000"), 2: money("-4.0000")}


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
        ((2, 2, 2, 0, 0), {**MONEY, 2: money("-4.0001")}),  # a changed amount
        ((2, 2, 2, 0, 0), {**MONEY, 2: money("-4.0000", ("00", "", 0))}),  # an update not applied
    ],
)
def test_layer3_fails_on_any_difference(
    counts: tuple[int, int, int, int, int], staging: layer3.Rows
) -> None:
    result = layer3.compare_table(layer3.LayerCounts(*counts), MONEY, staging)
    assert layer3.table_status(result) == FAIL
    assert result.diff_count > 0


def test_layer3_accepts_a_later_version_in_staging() -> None:
    counts = layer3.LayerCounts(bronze=2, silver=2, clean=2, quarantine=0, duplicates=0)
    later = {key: layer3.Row(V2, row.money) for key, row in MONEY.items()}
    assert layer3.table_status(layer3.compare_table(counts, MONEY, later)) == PASS


def test_a_run_that_cannot_collect_is_incomplete_and_alerts() -> None:
    result = layers_cli.unchecked(2, DAY, TimeoutError("host and password stay out"))
    assert result.status == INCOMPLETE
    assert result.details == {"error": "TimeoutError"}
    assert rec_alerting.severity(result) == "WARNING"


def test_a_good_run_supersedes_an_earlier_collection_failure() -> None:
    assert layers_cli.collected(2, DAY).status == PASS
    assert layers_cli.collected(2, DAY).name == layers_cli.unchecked(2, DAY, OSError()).name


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
            "source_event_serial_no": [None, 1],
            "amount": pa.array([Decimal("7.0000"), Decimal("1.0000")], pa.decimal128(19, 4)),
            "currency": ["USD", "USD"],
        },
    )
    newest = lake.clean_rows(clean, "TRANSFERS", day, "transfer_id", has_money=True)
    assert newest == {1: layer3.Row(("02", "", 0), (Decimal("7.0000"), "USD"))}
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

        def starttls(self, **_: Any) -> None:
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

    def cursor(self) -> Recorder:
        return self

    def executemany(self, query: str, rows: list[tuple[Any, ...]]) -> None:
        for parameters in rows:
            self.execute(query, parameters)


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
    assert connection.calls[0][1][-1] is None  # a full-day run has no window end


def test_a_partial_run_records_where_it_stopped() -> None:
    connection = Recorder()
    now = datetime(2026, 12, 8, tzinfo=UTC)
    record_run(connection, UUID(int=2), "layer1", DAY, now, now, [check(PASS)], now)
    assert connection.calls[0][1][-1] == now


def test_bronze_reads_only_committed_files(tmp_path: Path) -> None:
    day = DAY.isoformat()
    folder = tmp_path / "table_name=ACCOUNTS" / f"event_date={day}"
    folder.mkdir(parents=True)
    for name, offset in (("kept", 1), ("late", 2), ("orphan", 3), ("removed", 4)):
        columns = {"partition": [0], "offset": [offset], "value": ["v"]}
        pq.write_table(pa.table(columns), folder / f"{name}.parquet")

    def entry(name: str, action: str = "add") -> str:
        path = f"file:/data/bronze/table_name=ACCOUNTS/event_date={day}/{name}.parquet"
        return json.dumps({"path": path, "action": action})

    log = tmp_path / "_spark_metadata"
    log.mkdir()
    (log / "0").write_text(f"v1\n{entry('orphan')}\n")  # replaced by the compact file
    (log / "9.compact").write_text(f"v1\n{entry('kept')}\n{entry('removed')}\n")
    (log / "10").write_text(f"v1\n{entry('late')}\n{entry('removed', 'delete')}\n{entry('lost')}\n")
    assert sorted(lake.bronze_offsets(tmp_path, "ACCOUNTS", day)[0]) == [1, 2]
    assert lake.bronze_event_count(tmp_path, "ACCOUNTS", day) == 2


class Message:
    def __init__(self, offset: int, stamp: float) -> None:
        self._offset, self._stamp = offset, int(stamp * 1000)

    def error(self) -> None:
        return None

    def partition(self) -> int:
        return 0

    def offset(self) -> int:
        return self._offset

    def timestamp(self) -> tuple[int, int]:
        return (1, self._stamp)


class Consumer:
    """One partition per topic holding the given messages."""

    def __init__(self, messages: list[Message]) -> None:
        self.messages = messages
        self.pending: list[Message] = []

    def list_topics(self, topic: str, **_: Any) -> Any:
        metadata = type("Topic", (), {"partitions": {0: None}})
        return type("Cluster", (), {"topics": {topic: metadata}})

    def offsets_for_times(self, partitions: list[Any], **_: Any) -> list[Any]:
        return [type("Position", (), {"partition": 0, "offset": 0}) for _ in partitions]

    def get_watermark_offsets(self, _: Any) -> tuple[int, int]:
        return (0, len(self.messages))

    def assign(self, _: Any) -> None:
        self.pending = list(self.messages)

    def consume(self, *_: Any, **__: Any) -> list[Message]:
        batch, self.pending = self.pending, []
        return batch

    def pause(self, _: Any) -> None: ...


def test_layer2_counts_only_records_stamped_on_the_date(tmp_path: Path) -> None:
    start = datetime(2026, 12, 7, tzinfo=UTC).timestamp()
    consumer = Consumer(
        [
            Message(0, start - 1),
            Message(1, start),
            Message(2, start + 86_399),
            Message(3, start + 86_400),
        ]
    )
    checks, rows = layers_cli.run_layer2(consumer, UUID(int=1), DAY, tmp_path)
    assert len(checks) == len(rows) == 5
    assert {c.details["missing"] for c in checks} == {2}


class Reader:
    """Answers each query with the next prepared result."""

    def __init__(self, *results: list[tuple[Any, ...]]) -> None:
        self.results = list(results)

    def execute(self, *_: Any) -> Reader:
        self.current = self.results.pop(0)
        return self

    def fetchone(self) -> tuple[Any, ...]:
        return self.current[0]

    def fetchall(self) -> list[tuple[Any, ...]]:
        return self.current


@pytest.mark.parametrize(
    ("found", "snapshots", "status"), [(0, 5, PASS), (1, 5, FAIL), (0, 0, INCOMPLETE)]
)
def test_layer4_status(found: int, snapshots: int, status: str) -> None:
    assert layers_cli.run_layer4(Reader([(found,)], [(snapshots,)]), DAY)[0].status == status


def test_layer3_is_incomplete_for_a_date_nothing_processed(tmp_path: Path) -> None:
    checks, rows = layers_cli.run_layer3(Reader(*[[]] * 5), UUID(int=1), DAY, tmp_path)
    assert {c.status for c in checks} == {INCOMPLETE}
    assert len(rows) == 5


def test_bronze_offsets_stop_at_the_cutoff(tmp_path: Path) -> None:
    folder = tmp_path / "table_name=ACCOUNTS" / f"event_date={DAY.isoformat()}"
    folder.mkdir(parents=True)
    stamps = [datetime(2026, 12, 7, 12, 0, 0), datetime(2026, 12, 7, 12, 55, 0)]  # noqa: DTZ001
    columns = {"partition": [0, 0], "offset": [1, 2], "kafka_timestamp": stamps}
    pq.write_table(
        pa.table(
            columns,
            schema=pa.schema(
                [
                    ("partition", pa.int32()),
                    ("offset", pa.int64()),
                    ("kafka_timestamp", pa.timestamp("ns")),
                ]
            ),
        ),
        folder / "a.parquet",
    )
    cutoff = datetime(2026, 12, 7, 12, 50, tzinfo=UTC)
    assert lake.bronze_offsets(tmp_path, "ACCOUNTS", DAY.isoformat(), cutoff) == {0: [1]}
    assert lake.bronze_offsets(tmp_path, "ACCOUNTS", DAY.isoformat()) == {0: [1, 2]}
