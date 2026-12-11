"""``banking-reconcile``: layers 2 (Kafka to Bronze), 3 (Bronze to staging) and 4 (balances).

Exit code 0 when every check passes, 1 otherwise. Layer 1 is ``banking-reconcile-l1``.
"""

from __future__ import annotations

import argparse
import logging
import os
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

import psycopg
from confluent_kafka import Consumer, TopicPartition
from psycopg import sql

from banking_cdc.config import load_env_file, required
from banking_cdc.logging_setup import configure_logging
from banking_cdc.reconciliation import lake, layer2, layer3
from banking_cdc.reconciliation.audit import record_run
from banking_cdc.reconciliation.checks import (
    FAIL,
    INCOMPLETE,
    PASS,
    Check,
    collected,
    percentage,
    unchecked,
)
from banking_cdc.reconciliation.layer1 import TABLES, TOPIC_RETENTION, window
from banking_cdc.reconciliation.rec_alerting import alert, handlers_from_env

LOG = logging.getLogger(__name__)
TOPIC_PREFIX = "banking.BankingDB.dbo."

LAYER2_INSERT = (
    "INSERT INTO reconciliation.layer2_cdc_to_landing (run_id, topic, partition, check_date, "
    "kafka_offset_count, parquet_record_count, diff_count, diff_pct, duplicate_count, status) "
    "VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)"
)
LAYER3_INSERT = (
    "INSERT INTO reconciliation.layer3_landing_to_warehouse (run_id, table_name, check_date, "
    "bronze_count, silver_count, clean_count, quarantine_count, duplicate_count, staging_count, "
    "acceptance_rate, diff_count, diff_pct, status) "
    "VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)"
)


def kafka_offsets(consumer: Any, topic: str, start: datetime, end: datetime) -> dict[int, set[int]]:
    """Offsets of the records stamped inside the window, by partition."""
    partitions = consumer.list_topics(topic, timeout=30).topics[topic].partitions
    if not partitions:
        raise RuntimeError(f"Topic {topic} does not exist")
    margin = timedelta(hours=1)  # record timestamps are not strictly ordered by offset
    since_ms = int((start - margin).timestamp() * 1000)
    positions = consumer.offsets_for_times(
        [TopicPartition(topic, p, since_ms) for p in partitions], timeout=30
    )
    offsets: dict[int, set[int]] = {p: set() for p in partitions}
    ends: dict[int, int] = {}
    assignment = []
    for position in positions:
        high = consumer.get_watermark_offsets(TopicPartition(topic, position.partition))[1]
        if 0 <= position.offset < high:
            ends[position.partition] = high
            assignment.append(position)
    consumer.assign(assignment)
    start_ms, end_ms = start.timestamp() * 1000, end.timestamp() * 1000
    stop_ms = (end + margin).timestamp() * 1000
    while ends:
        messages = consumer.consume(10_000, timeout=30)
        if not messages:
            raise RuntimeError(f"Timed out reading {topic}; the result would be incomplete")
        for item in messages:
            if item.error():
                raise RuntimeError(f"Kafka error on {topic}: {item.error()}")
            partition = item.partition()
            if partition not in ends:
                continue
            stamp = item.timestamp()[1]
            if start_ms <= stamp < end_ms:
                offsets[partition].add(item.offset())
            if item.offset() >= ends[partition] - 1 or stamp >= stop_ms:
                del ends[partition]
                consumer.pause([TopicPartition(topic, partition)])
    return offsets


def run_layer2(
    consumer: Any, run_id: UUID, day: date, data: Path, until: datetime | None = None
) -> tuple[list[Check], list[tuple[Any, ...]]]:
    start, end = window(day, until)
    now = datetime.now(UTC)  # only to judge whether the window can be proven at all
    complete = end <= now and start >= now - TOPIC_RETENTION
    checks: list[Check] = []
    rows: list[tuple[Any, ...]] = []
    for table in TABLES:
        topic = TOPIC_PREFIX + table
        sent = kafka_offsets(consumer, topic, start, end)
        landed = lake.bronze_offsets(data / "bronze", table, day.isoformat(), end)
        for partition in sorted(sent.keys() | landed.keys()):
            result = layer2.compare_partition(sent.get(partition, ()), landed.get(partition, ()))
            status = layer2.partition_status(result, window_complete=complete)
            pct = percentage(result.diff_count, result.kafka_count)
            details = {
                "missing": result.missing_count,
                "unexpected": result.unexpected_count,
                "missing_offsets": list(result.missing_ranges),
            }
            checks.append(Check(2, f"{table}[{partition}]", day, status, pct, details))
            rows.append(
                (
                    run_id,
                    topic,
                    partition,
                    day,
                    result.kafka_count,
                    result.bronze_count,
                    result.diff_count,
                    pct,
                    result.duplicate_count,
                    status,
                )
            )
    return checks, rows


def _staging_rows(
    connection: Any, table: str, key: str, keys: list[int], *, has_money: bool
) -> dict[int, layer3.Row]:
    version = ["source_commit_lsn", "source_change_lsn", "source_event_serial_no"]
    columns = [key, *version, "amount", "currency"] if has_money else [key, *version]
    query = sql.SQL("SELECT {} FROM staging.{} WHERE {} = ANY(%s)").format(
        sql.SQL(", ").join(map(sql.Identifier, columns)),
        sql.Identifier(f"stg_{table.lower()}"),
        sql.Identifier(key),
    )
    return {
        row[0]: layer3.Row(
            layer3.version_of(row[1], row[2], row[3]), (row[4], row[5]) if has_money else None
        )
        for row in connection.execute(query, (keys,)).fetchall()
    }


def run_layer3(
    reader: Any, run_id: UUID, day: date, data: Path
) -> tuple[list[Check], list[tuple[Any, ...]]]:
    text = day.isoformat()
    checks: list[Check] = []
    rows: list[tuple[Any, ...]] = []
    for table, (key, has_money) in TABLES.items():
        counts = layer3.LayerCounts(
            bronze=lake.bronze_event_count(data / "bronze", table, text),
            silver=lake.row_count(data / "silver", table, text),
            clean=lake.row_count(data / "clean", table, text),
            quarantine=lake.row_count(data / "quarantine", table, text),
            duplicates=lake.removed_duplicates(data / "dq", table, text),
        )
        clean = lake.clean_rows(data / "clean", table, text, key, has_money=has_money)
        staging = _staging_rows(reader, table, key, list(clean), has_money=has_money)
        result = layer3.compare_table(counts, clean, staging)
        status = layer3.table_status(result)
        pct = percentage(result.diff_count, counts.bronze)
        details = {
            "bronze": counts.bronze,
            "silver": counts.silver,
            "clean": counts.clean,
            "quarantine": counts.quarantine,
            "duplicates": counts.duplicates,
            "missing_in_staging": result.missing_count,
            "mismatched": result.mismatched_count,
            "clean_totals": result.clean_totals,
            "staging_totals": result.staging_totals,
        }
        checks.append(Check(3, table, day, status, pct, details))
        rows.append(
            (
                run_id,
                table,
                day,
                counts.bronze,
                counts.silver or 0,
                counts.clean or 0,
                counts.quarantine or 0,
                counts.duplicates or 0,
                result.staging_count,
                result.acceptance_rate,
                result.diff_count,
                pct,
                status,
            )
        )
    return checks, rows


def run_layer4(reader: Any, day: date) -> list[Check]:
    """The proof view covers every stored day; the date says which snapshot had to exist."""
    found = reader.execute("SELECT count(*) FROM gold.rec_balance_proof").fetchone()[0]
    snapshots = reader.execute(
        "SELECT count(*) FROM gold.fct_daily_balances WHERE balance_date = %s", (day,)
    ).fetchone()[0]
    status = FAIL if found else PASS if snapshots else INCOMPLETE
    details = {"discrepancies": found, "snapshots_on_date": snapshots}
    return [Check(4, "balance_proof", day, status, percentage(found, snapshots), details)]


def _connect(user: str, password_variable: str) -> Any:
    env = os.environ
    return psycopg.connect(
        host=env.get("POSTGRES_HOST", "localhost"),
        port=env.get("POSTGRES_PORT", "5432"),
        dbname=required("POSTGRES_DB"),
        user=user,
        password=required(password_variable),
    )


def collect(
    layer: int, run_id: UUID, day: date, data: Path, until: datetime | None = None
) -> tuple[list[Check], list[tuple[Any, ...]]]:
    """Run one layer: its checks and the rows for its own table."""
    if layer == 2:
        consumer = Consumer(
            {
                "bootstrap.servers": os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
                "group.id": "reconciliation-consumer",
                "enable.auto.commit": False,
            }
        )
        try:
            return run_layer2(consumer, run_id, day, data, until)
        finally:
            consumer.close()
    # dbt's login can read staging and gold; recon_writer can only insert results.
    with _connect("dw_transformer", "DW_TRANSFORMER_PASSWORD") as reader:
        if layer == 3:
            return run_layer3(reader, run_id, day, data)
        return run_layer4(reader, day), []


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--layer", type=int, choices=(2, 3, 4), required=True)
    parser.add_argument("--date", type=date.fromisoformat, required=True, help="UTC date")
    parser.add_argument("--data", type=Path, default=Path("data"), help="lake root folder")
    parser.add_argument(
        "--until", type=datetime.fromisoformat, help="layer 2 only: stop at this UTC instant"
    )
    args = parser.parse_args()
    if args.until is not None and args.layer != 2:
        parser.error("--until applies to layer 2 only")
    try:
        start, end = window(args.date, args.until)
    except ValueError as error:
        parser.error(str(error))
    # Only a window shorter than the day is partial; --until at midnight is the full day.
    window_end = end if end < start + timedelta(days=1) else None

    load_env_file(Path(".env"))
    configure_logging()
    run_id, started = uuid4(), datetime.now(UTC)
    insert = {2: LAYER2_INSERT, 3: LAYER3_INSERT}.get(args.layer, "")
    try:
        checks, rows = collect(args.layer, run_id, args.date, args.data, args.until)
        checks.append(collected(args.layer, args.date))
    except Exception as error:  # whatever broke, the audit must not keep showing the last PASS
        LOG.error("layer%d could not be checked: %s", args.layer, type(error).__name__)
        checks, rows = [unchecked(args.layer, args.date, error)], []

    with _connect("recon_writer", "RECON_WRITER_PASSWORD") as warehouse:
        outcome = record_run(
            warehouse,
            run_id,
            f"layer{args.layer}",
            args.date,
            started,
            datetime.now(UTC),
            checks,
            window_end,
        )
        if rows:
            warehouse.cursor().executemany(insert, rows)
    for check in checks:
        LOG.info("layer%d %s %s diff=%s%%", check.layer, check.name, check.status, check.diff_pct)
    alert(checks, os.environ, handlers_from_env(os.environ))
    raise SystemExit(0 if outcome == PASS else 1)


if __name__ == "__main__":
    main()
