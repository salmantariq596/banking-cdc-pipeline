"""Silver transformation tests. They need Spark, so they run in the Spark image: make test-spark."""

from __future__ import annotations

import datetime as dt
import json
import os
import tempfile
import unittest
from decimal import Decimal
from typing import Any

try:
    from pyspark.sql import Row
except ImportError as error:  # the host has no Spark
    raise unittest.SkipTest("pyspark is not installed") from error

from banking_cdc.silver.cdc_processor import process, spark_session
from banking_cdc.silver.columns import COLUMNS, MAY_BE_MISSING_THROUGH

DAY = dt.date(2026, 1, 15)
COMMITTED_MS = 1_768_471_200_123  # 2026-01-15T10:00:00.123Z


def transaction(amount: str = "-12.5000", **extra: Any) -> dict[str, Any]:
    return {
        **dict.fromkeys(COLUMNS["TRANSACTIONS"]),  # Debezium sends every column, null or not
        "transaction_id": 1,
        "account_id": 7,
        "amount": amount,
        "balance_after": "100.0001",
        "transaction_date": COMMITTED_MS,
        "posting_date": (DAY - dt.date(1970, 1, 1)).days,
        **extra,
    }


def customer(**extra: Any) -> dict[str, Any]:
    return {
        **dict.fromkeys(COLUMNS["CUSTOMERS"]),
        "customer_id": 1,
        "customer_number": "C1",
        "created_at": COMMITTED_MS,
        "updated_at": COMMITTED_MS,
        **extra,
    }


def event(op: str, before: Any = None, after: Any = None) -> str:
    source = {"ts_ms": COMMITTED_MS, "commit_lsn": "0000002a:1", "change_lsn": None}
    return json.dumps(
        {"op": op, "ts_ms": COMMITTED_MS + 5, "before": before, "after": after, "source": source}
    )


class SilverTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.spark = spark_session()

    @classmethod
    def tearDownClass(cls) -> None:
        cls.spark.stop()

    def run_day(
        self,
        values: list[str | None],
        root: str | None = None,
        table: str = "TRANSACTIONS",
        day: dt.date = DAY,
    ) -> tuple[dict[str, int], str]:
        root = root or tempfile.mkdtemp()
        rows = [
            Row(
                table_name=table,
                event_date=day,
                partition=0,
                offset=offset,
                kafka_timestamp=dt.datetime(2026, 1, 15, 10, tzinfo=dt.UTC),
                value=value,
            )
            for offset, value in enumerate(values)
        ]
        schema = (
            "table_name string, event_date date, partition int, offset long, "
            "kafka_timestamp timestamp, value string"
        )
        self.spark.createDataFrame(rows, schema).write.parquet(f"{root}/bronze")
        return process(self.spark, f"{root}/bronze", f"{root}/silver", day), f"{root}/silver"

    def silver(self, root: str) -> list[Any]:
        path = f"{root}/TRANSACTIONS/event_date={DAY}"
        return self.spark.read.parquet(path).orderBy("kafka_offset").collect()

    def test_all_four_operations_and_tombstones(self) -> None:
        counts, root = self.run_day(
            [
                event("r", after=transaction()),
                event("c", after=transaction()),
                event("u", before=transaction("1.0000"), after=transaction("2.0000")),
                event("d", before=transaction("3.0000")),
                None,
            ]
        )
        rows = self.silver(root)

        self.assertEqual(counts["TRANSACTIONS"], 4)
        self.assertEqual(counts["ACCOUNTS"], 0)
        self.assertEqual([r["cdc_op"] for r in rows], ["r", "c", "u", "d"])
        self.assertEqual(
            [r["amount"] for r in rows],
            [Decimal("-12.5000"), Decimal("-12.5000"), Decimal("2.0000"), Decimal("3.0000")],
        )
        self.assertEqual([r["is_deleted"] for r in rows], [False, False, False, True])
        self.assertIsNone(rows[0]["deleted_at"])
        self.assertIsNotNone(rows[3]["deleted_at"])

    def test_types_are_exact(self) -> None:
        _, root = self.run_day([event("c", after=transaction("922337203685477.5807"))])
        row = self.silver(root)[0]

        self.assertEqual(row["amount"], Decimal("922337203685477.5807"))
        self.assertEqual(row["posting_date"], DAY)
        self.assertEqual(row["transaction_date"].microsecond, 123_000)
        self.assertEqual(row["source_commit_lsn"], "0000002a:1")
        self.assertIsNone(row["transfer_id"])

    def test_rerun_replaces_the_partition(self) -> None:
        _, root = self.run_day([event("c", after=transaction())])
        bronze = root.removesuffix("silver") + "bronze"
        process(self.spark, bronze, root, DAY)

        self.assertEqual(len(self.silver(root)), 1)

    def test_bad_events_stop_the_job(self) -> None:
        bad = {
            "unknown operation": event("t", after=transaction()),
            "not json": "{",
            "no key": event("c", after=transaction(transaction_id=None)),
            "new column": event("c", after=transaction(surprise="x")),
            "missing column": event(
                "c", after={k: v for k, v in transaction().items() if k != "amount"}
            ),
        }
        for name, value in bad.items():
            with self.subTest(name), self.assertRaisesRegex(ValueError, "TRANSACTIONS"):
                self.run_day([value])

    def test_an_added_column_may_be_missing_only_up_to_its_cutover(self) -> None:
        cutover = MAY_BE_MISSING_THROUGH["CUSTOMERS"]["risk_rating"]
        old_shape = event("c", after={k: v for k, v in customer().items() if k != "risk_rating"})

        counts, root = self.run_day([old_shape], table="CUSTOMERS", day=cutover)
        row = self.spark.read.parquet(f"{root}/CUSTOMERS/event_date={cutover}").first()
        self.assertEqual(counts["CUSTOMERS"], 1)
        self.assertIsNone(row["risk_rating"])

        _, root = self.run_day(
            [event("c", after=customer(risk_rating="HIGH"))], table="CUSTOMERS", day=cutover
        )
        row = self.spark.read.parquet(f"{root}/CUSTOMERS/event_date={cutover}").first()
        self.assertEqual(row["risk_rating"], "HIGH")

        later = cutover + dt.timedelta(days=1)
        with self.assertRaisesRegex(ValueError, r"missing columns \['risk_rating'\]"):
            self.run_day([old_shape], table="CUSTOMERS", day=later)

    def test_unreadable_amount_fails(self) -> None:
        root = tempfile.mkdtemp()
        with self.assertRaises(Exception):  # noqa: B017 - Spark's cast error type
            self.run_day([event("c", after=transaction("twelve"))], root)
        self.assertFalse(os.path.exists(f"{root}/silver"))  # no table was written

    def test_missing_day_fails(self) -> None:
        _, root = self.run_day([event("c", after=transaction())])
        bronze = root.removesuffix("silver") + "bronze"
        with self.assertRaisesRegex(ValueError, "no Bronze data"):
            process(self.spark, bronze, root, dt.date(2026, 1, 16))


if __name__ == "__main__":
    unittest.main()
