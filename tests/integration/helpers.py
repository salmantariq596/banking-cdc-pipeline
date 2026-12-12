"""Small builders shared by the integration tests."""

from __future__ import annotations

import uuid
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any

from banking_cdc.generator.model import AccountProfile, AccountType, CustomerProfile


def unique(prefix: str) -> str:
    return f"{prefix}{uuid.uuid4().hex[:12].upper()}"


def account(gw: Any, currency: str = "USD", opening: str = "100.00") -> int:
    """A new customer with one account holding ``opening``; returns the account id."""
    number = unique("IT")
    customer_id = gw.create_customer(
        CustomerProfile(
            number[:20],
            "Integration Test",
            f"{number.lower()}@example.com",
            "+971500000000",
            None,
            None,
            None,
            datetime.now(tz=UTC),
        )
    )
    return int(
        gw.open_account(
            AccountProfile(
                unique("AEIT")[:34],
                number,
                AccountType.SAVINGS,
                currency,
                Decimal("0"),
                Decimal(opening),
                datetime.now(tz=UTC),
            ),
            customer_id,
        )
    )


class TopicTail:
    """Reads a Debezium topic from the moment of creation and waits for given primary keys."""

    def __init__(self, table: str, key: str, offsets: dict[int, int] | None = None) -> None:
        import os
        import uuid as _uuid

        from confluent_kafka import Consumer, TopicPartition

        from banking_cdc.bronze.decode import registry_lookup

        self.key = key
        self.lookup = registry_lookup(
            os.environ.get("SCHEMA_REGISTRY_URL", "http://localhost:8081")
        )
        topic = f"banking.BankingDB.dbo.{table}"
        self.consumer = Consumer(
            {
                "bootstrap.servers": os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
                "group.id": f"it-{_uuid.uuid4().hex}",
                "enable.auto.commit": False,
            }
        )
        partitions = self.consumer.list_topics(topic, timeout=30).topics[topic].partitions
        # where to start: the given offsets, else the end of each partition right now
        self.start_offsets: dict[int, int] = offsets or {
            p: self.consumer.get_watermark_offsets(TopicPartition(topic, p), timeout=30)[1]
            for p in partitions
        }
        self.consumer.assign([TopicPartition(topic, p, o) for p, o in self.start_offsets.items()])

    def wait_for(self, ids: set[int], timeout: float) -> dict[int, dict[str, Any]]:
        """The ``after`` image of each id once seen; raises TimeoutError listing what is missing."""
        import time

        from banking_cdc.bronze.decode import decode_avro

        found: dict[int, dict[str, Any]] = {}
        deadline = time.monotonic() + timeout
        while len(found) < len(ids) and time.monotonic() < deadline:
            message = self.consumer.poll(1.0)
            payload = message.value() if message is not None and not message.error() else None
            if payload is None:
                continue
            after = decode_avro(payload, self.lookup).get("after")
            if after and after[self.key] in ids:
                found[after[self.key]] = after
        if len(found) < len(ids):
            raise TimeoutError(f"not seen after {timeout}s: {sorted(ids - set(found))}")
        return found

    def close(self) -> None:
        self.consumer.close()
