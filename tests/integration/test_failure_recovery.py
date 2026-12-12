"""Kafka down while the source keeps writing: nothing is lost after the broker returns (Task 29).

This stops the broker container, so it only runs when ``RUN_DISRUPTIVE_TESTS=1``:

    RUN_DISRUPTIVE_TESTS=1 pytest tests/integration/test_failure_recovery.py -m integration

Debezium keeps its position in the SQL Server log, so a broker outage delays events but does not
drop them.
"""

from __future__ import annotations

import json
import os
import subprocess
import time
import urllib.request
from decimal import Decimal

import pytest

from banking_cdc.generator.model import Channel, PostingKind, PostTransaction
from tests.integration.helpers import TopicTail, account, unique

pytestmark = [
    pytest.mark.integration,
    pytest.mark.skipif(
        os.environ.get("RUN_DISRUPTIVE_TESTS") != "1", reason="stops the Kafka container"
    ),
]
BROKER = "banking-kafka"
CONNECTOR = "banking-sqlserver-connector"


def _docker(*args: str) -> None:
    subprocess.run(["docker", *args], check=True, capture_output=True, timeout=180)  # noqa: S603, S607


def _connector_state() -> str:
    # read here: the settings fixture loads .env after this module is imported
    connect = os.environ.get("KAFKA_CONNECT_URL", "http://localhost:8083")
    try:
        with urllib.request.urlopen(f"{connect}/connectors/{CONNECTOR}/status", timeout=5) as r:  # noqa: S310
            status = json.load(r)
    except OSError:
        return "UNREACHABLE"
    states = [status["connector"]["state"], *(t["state"] for t in status["tasks"])]
    return "RUNNING" if status["tasks"] and set(states) == {"RUNNING"} else ",".join(states)


def _wait_broker(timeout: float) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        health = subprocess.run(  # noqa: S603
            ["docker", "inspect", "-f", "{{.State.Health.Status}}", BROKER],  # noqa: S607
            capture_output=True,
            text=True,
            timeout=30,
            check=False,
        ).stdout.strip()
        if health == "healthy":
            return
        time.sleep(5)
    raise TimeoutError(f"{BROKER} is not healthy after {timeout}s")


def _wait_running(timeout: float) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if _connector_state() == "RUNNING":
            return
        time.sleep(5)
    raise TimeoutError(f"connector is {_connector_state()} after {timeout}s")


def test_events_written_while_kafka_is_down_arrive_after_it_returns(gateway) -> None:  # type: ignore[no-untyped-def]
    acct = account(gateway)
    before = TopicTail("TRANSACTIONS", "transaction_id")
    start = before.start_offsets
    before.close()
    ids: set[int] = set()
    _docker("stop", BROKER)
    try:
        for amount in ("1.00", "2.00", "3.00"):
            result = gateway.post_transaction(
                PostTransaction(
                    unique("REC"),
                    acct,
                    PostingKind.DEPOSIT,
                    Decimal(amount),
                    Channel.ATM,
                    "recovery",
                )
            )
            ids.add(result.transaction_id)
    finally:
        _docker("start", BROKER)
    _wait_broker(600)
    _wait_running(300)
    after = TopicTail("TRANSACTIONS", "transaction_id", offsets=start)
    try:
        seen = after.wait_for(ids, 300)
    finally:
        after.close()
    assert set(seen) == ids
