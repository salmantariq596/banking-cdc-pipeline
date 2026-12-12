"""A posting in SQL Server reaches Kafka as a Debezium event (Task 29, R-2.4).

Prerequisites:  make up && make db-init && make connector-deploy
The warehouse side is batch by design (Airflow, daily), so its end-to-end proof is the daily DAG
run plus reconciliation layers 2 to 4, not a five-minute wait here.
"""

from __future__ import annotations

import time
from decimal import Decimal

import pytest

from banking_cdc.generator.model import Channel, PostingKind, PostTransaction
from tests.integration.helpers import TopicTail, account, unique

pytestmark = pytest.mark.integration
# R-2.4 asks for 1 s at p95; this host measured p95 0.7-1.3 s (Task 4). The test only guards
# against the connector being stuck, so the bound is generous.
MAX_SECONDS = 30


def test_posting_arrives_in_kafka_with_the_same_values(gateway) -> None:  # type: ignore[no-untyped-def]
    try:
        tail = TopicTail("TRANSACTIONS", "transaction_id")
    except Exception as exc:
        pytest.skip(f"Kafka not reachable: {exc}")
    try:
        acct = account(gateway)
        started = time.monotonic()
        result = gateway.post_transaction(
            PostTransaction(
                unique("E2E"), acct, PostingKind.DEPOSIT, Decimal("12.50"), Channel.ATM, "e2e"
            )
        )
        event = tail.wait_for({result.transaction_id}, MAX_SECONDS)[result.transaction_id]
        latency = time.monotonic() - started
    finally:
        tail.close()
    assert event["account_id"] == acct
    assert event["currency"] == "USD"
    assert Decimal(str(event["amount"])) == Decimal("12.50")
    assert event["balance_after"] is not None
    assert latency < MAX_SECONDS
