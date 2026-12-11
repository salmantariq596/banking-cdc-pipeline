"""Record consumer lag and connector state, and alert on them (R-20.1, Task 23).

Exit code 1 when something needs attention, so the scheduler marks the run failed.
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import urllib.request
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import psycopg

from banking_cdc.config import load_env_file, required
from banking_cdc.logging_setup import configure_logging

LOG = logging.getLogger(__name__)
CONNECTOR = "banking-sqlserver-connector"
# Kafka Streams uses its application id as the consumer group id.
GROUPS = ("fraud-detection", "pii-masking")
MAX_LAG = 10_000


@dataclass(frozen=True, slots=True)
class Lag:
    group: str
    topic: str
    partition: int
    lag: int


def connector_state(status: Mapping[str, Any]) -> str:
    """RUNNING only if the connector and every one of its tasks is."""
    states = [status["connector"]["state"], *(task["state"] for task in status["tasks"])]
    if not status["tasks"]:
        return "NO_TASKS"
    return next((state for state in states if state != "RUNNING"), "RUNNING")


def problems(
    lags: Sequence[Lag], state: str, max_lag: int = MAX_LAG, groups: Sequence[str] = ()
) -> list[str]:
    """What needs attention. A group in ``groups`` with no measurement at all is a problem."""
    found = [
        f"lag {item.lag} on {item.topic}[{item.partition}] for {item.group}"
        for item in lags
        if item.lag > max_lag
    ]
    measured = {item.group for item in lags}
    found += [
        f"group {group} has no committed offsets" for group in groups if group not in measured
    ]
    if state != "RUNNING":
        found.append(f"connector {CONNECTOR} is {state}")
    return found


def read_lag(bootstrap: str, groups: Sequence[str]) -> list[Lag]:
    """Committed offset against the end of the partition, for each group that has committed."""
    from confluent_kafka import Consumer, ConsumerGroupTopicPartitions, TopicPartition
    from confluent_kafka.admin import AdminClient

    admin = AdminClient({"bootstrap.servers": bootstrap})
    consumer = Consumer({"bootstrap.servers": bootstrap, "group.id": "monitoring"})
    lags: list[Lag] = []
    try:
        for group in groups:
            request = [ConsumerGroupTopicPartitions(group)]
            result = admin.list_consumer_group_offsets(request)[group].result(timeout=30)
            committed = {
                (p.topic, p.partition): p.offset for p in result.topic_partitions if p.offset >= 0
            }
            for topic in sorted({topic for topic, _ in committed}):
                # a partition the group never committed has everything still to read
                partitions = consumer.list_topics(topic, timeout=30).topics[topic].partitions
                for partition in sorted(partitions):
                    low, high = consumer.get_watermark_offsets(
                        TopicPartition(topic, partition), timeout=30
                    )
                    position = committed.get((topic, partition), low)
                    lags.append(Lag(group, topic, partition, max(high - position, 0)))
    finally:
        consumer.close()
    return lags


def read_connector(url: str) -> str:
    """The connector's state, or UNREACHABLE: an unanswered question is not a healthy one."""
    if not url.startswith(("http://", "https://")):
        raise ValueError("KAFKA_CONNECT_URL must be an http(s) URL")
    try:
        with urllib.request.urlopen(  # noqa: S310 - scheme checked above
            f"{url}/connectors/{CONNECTOR}/status", timeout=15
        ) as response:
            return connector_state(json.load(response))
    except OSError:
        return "UNREACHABLE"


def store(connection: Any, lags: Sequence[Lag], state: str) -> None:
    connection.cursor().executemany(
        "INSERT INTO monitoring.kafka_metrics (group_id, topic, partition, lag) "
        "VALUES (%s, %s, %s, %s)",
        [(item.group, item.topic, item.partition, item.lag) for item in lags],
    )
    connection.execute(
        "INSERT INTO monitoring.connector_status (connector_name, status) VALUES (%s, %s)",
        (CONNECTOR, state),
    )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.parse_args()
    load_env_file(Path(".env"))
    configure_logging()
    env = os.environ
    lags = read_lag(env.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"), GROUPS)
    state = read_connector(env.get("KAFKA_CONNECT_URL", "http://localhost:8083"))
    with psycopg.connect(
        host=env.get("POSTGRES_HOST", "localhost"),
        port=env.get("POSTGRES_PORT", "5432"),
        dbname=required("POSTGRES_DB"),
        user="recon_writer",
        password=required("RECON_WRITER_PASSWORD"),
    ) as warehouse:
        store(warehouse, lags, state)
    found = problems(lags, state, groups=GROUPS)
    for problem in found:
        LOG.error("%s", problem)
    raise SystemExit(1 if found else 0)


if __name__ == "__main__":
    main()
