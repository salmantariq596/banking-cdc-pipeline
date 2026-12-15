"""``banking-reconcile-l1``: compare CDC change tables with Debezium topics for one date.

Exit code 0 when every table passes, 1 otherwise, so a scheduler can alert on it (R-9.5).
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import re
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any
from uuid import uuid4

import psycopg
import pymssql
from confluent_kafka import Consumer, TopicPartition

from banking_cdc.bronze.decode import decode_avro, registry_lookup
from banking_cdc.config import load_env_file, required
from banking_cdc.logging_setup import configure_logging
from banking_cdc.reconciliation.audit import record_run
from banking_cdc.reconciliation.checks import Check, collected, unchecked
from banking_cdc.reconciliation.layer1 import (
    TABLES,
    Change,
    Result,
    change_from_event,
    compare,
    source_covers,
    status,
    window,
)
from banking_cdc.reconciliation.rec_alerting import alert, handlers_from_env

LOG = logging.getLogger(__name__)
TOPIC_PREFIX = "banking.BankingDB.dbo."
_OPERATIONS = {1: "d", 2: "c", 4: "u"}  # 3 is the before image of an update
_INSTANCE = re.compile(r"dbo_[A-Z]+(_v[0-9]+)?")


def capture_instance(instances: list[tuple[str, datetime | None]], start: datetime) -> str:
    """The capture instance to read for a window starting at ``start``.

    A table has two instances while a new column is rolled out (ADR-0021); both capture every
    change while they exist. Take the newest one that already existed at ``start``, or the oldest
    if none did (the coverage check then reports the window as not reconcilable).
    """
    if not instances:
        raise RuntimeError("the table has no CDC capture instance")
    ordered = sorted(instances, key=lambda i: i[1] or datetime.max.replace(tzinfo=UTC))
    covering = [name for name, since in ordered if since is not None and since <= start]
    name = covering[-1] if covering else ordered[0][0]
    if not _INSTANCE.fullmatch(name):
        raise RuntimeError(f"unexpected capture instance name {name!r}")
    return name


def read_source(
    connection: Any, table: str, start: datetime, end: datetime
) -> tuple[list[Change], bool]:
    """Changes committed in the window, and whether the window can be reconciled."""
    key_column, has_money = TABLES[table]
    money = ", ct.amount, ct.currency" if has_money else ""
    with connection.cursor() as cursor:
        cursor.execute(
            "SELECT capture_instance, sys.fn_cdc_map_lsn_to_time(start_lsn), "
            "(SELECT MAX(tran_end_time) FROM cdc.lsn_time_mapping) "
            # by name, not OBJECT_ID: the reconciler login may not see the table's metadata
            "FROM cdc.change_tables WHERE capture_instance = %s "
            "OR capture_instance LIKE %s ESCAPE '!'",
            (f"dbo_{table}", f"dbo!_{table}!_v%"),
        )
        # SQL Server runs in UTC, so its commit times are naive UTC.
        rows = [
            (name, since.replace(tzinfo=UTC) if since else None, latest)
            for name, since, latest in cursor.fetchall()
        ]
        instance = capture_instance([(name, since) for name, since, _ in rows], start)
        first = next(since for name, since, _ in rows if name == instance)
        last = rows[0][2].replace(tzinfo=UTC) if rows[0][2] else None
        # Identifiers come from the TABLES constant and the checked instance name; values are
        # parameters.
        query = (
            f"SELECT ct.__$start_lsn, ct.__$seqval, ct.__$operation, ct.{key_column}{money} "  # noqa: S608
            f"FROM cdc.{instance}_CT AS ct "
            "JOIN cdc.lsn_time_mapping AS m ON m.start_lsn = ct.__$start_lsn "
            "WHERE ct.__$operation IN (1, 2, 4) "
            "AND m.tran_end_time >= %s AND m.tran_end_time < %s"
        )
        cursor.execute(query, (start.replace(tzinfo=None), end.replace(tzinfo=None)))
        changes = [
            Change(
                commit_lsn=bytes(r[0]).hex(),
                change_lsn=bytes(r[1]).hex(),
                op=_OPERATIONS[r[2]],
                key=r[3],
                amount=r[4] if has_money else None,
                currency=r[5] if has_money else None,
            )
            for r in cursor.fetchall()
        ]
    return changes, source_covers(start, end, first=first, last=last, now=datetime.now(UTC))


def read_topic(
    consumer: Any, lookup: Any, table: str, start: datetime, end: datetime
) -> list[Change]:
    """Changes in the topic whose source commit time falls in the window."""
    topic = TOPIC_PREFIX + table
    partitions = consumer.list_topics(topic, timeout=30).topics[topic].partitions
    if not partitions:
        raise RuntimeError(f"Topic {topic} does not exist")
    # A record is produced after its commit; the margin absorbs small clock differences.
    since_ms = int((start - timedelta(hours=1)).timestamp() * 1000)
    positions = consumer.offsets_for_times(
        [TopicPartition(topic, p, since_ms) for p in partitions], timeout=30
    )
    ends: dict[int, int] = {}
    assignment = []
    for position in positions:
        high = consumer.get_watermark_offsets(TopicPartition(topic, position.partition))[1]
        if 0 <= position.offset < high:
            ends[position.partition] = high
            assignment.append(position)
    consumer.assign(assignment)

    start_ms, end_ms = start.timestamp() * 1000, end.timestamp() * 1000
    changes: list[Change] = []
    while ends:
        message = consumer.poll(30)
        if message is None:
            raise RuntimeError(f"Timed out reading {topic}; the result would be incomplete")
        if message.error():
            raise RuntimeError(f"Kafka error on {topic}: {message.error()}")
        partition = message.partition()
        if partition not in ends:
            continue
        if message.value() is not None:  # tombstones carry no change
            event = decode_avro(message.value(), lookup)
            if start_ms <= event["source"]["ts_ms"] < end_ms:
                change = change_from_event(table, event)
                if change is not None:
                    changes.append(change)
        if message.offset() >= ends[partition] - 1:
            del ends[partition]
            consumer.pause([TopicPartition(topic, partition)])
    return changes


def store(
    connection: Any, table: str, day: date, end: datetime, outcome: str, result: Result
) -> None:
    connection.execute(
        "INSERT INTO reconciliation.layer1_source_to_cdc (table_name, check_date, window_end, "
        "source_count, cdc_count, diff_count, diff_pct, missing_count, unexpected_count, "
        "mismatched_count, duplicate_count, source_hash, cdc_hash, source_totals, cdc_totals, "
        "status) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)",
        (
            table,
            day,
            end,
            result.source_count,
            result.cdc_count,
            result.diff_count,
            result.diff_pct,
            result.missing_count,
            result.unexpected_count,
            result.mismatched_count,
            result.duplicate_count,
            result.source_hash,
            result.cdc_hash,
            json.dumps(result.source_totals),
            json.dumps(result.cdc_totals),
            outcome,
        ),
    )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--date", type=date.fromisoformat, required=True, help="UTC business date")
    parser.add_argument(
        "--until",
        type=datetime.fromisoformat,
        help="stop at this UTC instant, for a date that is still open",
    )
    args = parser.parse_args()
    start, end = window(args.date, args.until)
    # Only a window shorter than the day is partial; --until at the next midnight is the full day.
    window_end = end if end < start + timedelta(days=1) else None

    load_env_file(Path(".env"))
    configure_logging()
    env = os.environ
    lookup = registry_lookup(env.get("SCHEMA_REGISTRY_URL", "http://localhost:8081"))
    consumer = Consumer(
        {
            "bootstrap.servers": env.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
            "group.id": "reconciliation-consumer",
            "enable.auto.commit": False,
        }
    )
    source = pymssql.connect(
        server=env.get("SQL_HOST", "localhost"),
        port=env.get("SQL_PORT", "1433"),
        database=env.get("SQL_DATABASE", "BankingDB"),
        user=env.get("RECON_DB_USER", "reconciler"),
        password=required("RECON_DB_PASSWORD"),
    )

    def connect_warehouse() -> psycopg.Connection[Any]:
        return psycopg.connect(
            host=env.get("POSTGRES_HOST", "localhost"),
            port=env.get("POSTGRES_PORT", "5432"),
            dbname=required("POSTGRES_DB"),
            user="recon_writer",  # insert-only (sql/warehouse/030)
            password=required("RECON_WRITER_PASSWORD"),
        )

    failed = False
    started = datetime.now(UTC)
    checks: list[Check] = []
    error: Exception | None = None
    try:
        with connect_warehouse() as warehouse:  # one transaction: all tables or none
            for table in TABLES:
                expected, complete = read_source(source, table, start, end)
                result = compare(expected, read_topic(consumer, lookup, table, start, end))
                outcome = status(result, source_complete=complete)
                store(warehouse, table, args.date, end, outcome, result)
                failed = failed or outcome != "PASS"
                details = {
                    "missing": result.missing_count,
                    "unexpected": result.unexpected_count,
                    "mismatched": result.mismatched_count,
                    "source_totals": result.source_totals,
                    "cdc_totals": result.cdc_totals,
                }
                checks.append(Check(1, table, args.date, outcome, result.diff_pct, details))
                LOG.log(
                    logging.INFO if outcome == "PASS" else logging.ERROR,
                    "layer1 %s %s: source=%d cdc=%d missing=%d unexpected=%d mismatched=%d "
                    "duplicates=%d",
                    table,
                    outcome,
                    result.source_count,
                    result.cdc_count,
                    result.missing_count,
                    result.unexpected_count,
                    result.mismatched_count,
                    result.duplicate_count,
                )
            checks.append(collected(1, args.date))
            record_run(
                warehouse,
                uuid4(),
                "layer1",
                args.date,
                started,
                datetime.now(UTC),
                checks,
                window_end,
            )
    except Exception as caught:  # the run rolled back; the audit must still show it failed
        error = caught
        LOG.error("layer1 could not be checked: %s", type(caught).__name__)
    finally:
        consumer.close()
        source.close()
    if error is not None:
        # Its own transaction: the failed one is gone. Tables that were already compared are
        # alerted on but not stored, because the run as a whole did not complete.
        incomplete = unchecked(1, args.date, error)
        with connect_warehouse() as warehouse:
            record_run(
                warehouse,
                uuid4(),
                "layer1",
                args.date,
                started,
                datetime.now(UTC),
                [incomplete],
                window_end,
            )
        checks.append(incomplete)
        failed = True
    alert(checks, env, handlers_from_env(env))
    raise SystemExit(1 if failed else 0)


if __name__ == "__main__":
    main()
