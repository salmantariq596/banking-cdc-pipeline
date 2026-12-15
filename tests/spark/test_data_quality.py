"""Deduplication, cleansing and validation tests (run in the Spark image: make test-spark)."""

from __future__ import annotations

import datetime as dt
import json
import tempfile
import unittest
from decimal import Decimal
from pathlib import Path
from typing import Any

try:
    from pyspark.sql import Row
except ImportError as error:  # the host has no Spark
    raise unittest.SkipTest("pyspark is not installed") from error

from banking_cdc.quality.data_quality import over_threshold, process, spark_session
from banking_cdc.silver.columns import COLUMNS

DAY = dt.date(2026, 1, 15)
NOW = dt.datetime(2026, 1, 15, 10, 0, tzinfo=dt.UTC)
SPARK_TYPE = {"epoch_millis": "timestamp", "epoch_days": "date"}
META = (
    "cdc_op string, cdc_ts_ms long, source_commit_lsn string, source_change_lsn string, "
    "source_event_serial_no long, source_committed_at timestamp, is_deleted boolean, "
    "deleted_at timestamp, kafka_partition int, kafka_offset long, kafka_timestamp timestamp, "
    "processed_at timestamp"
)


def schema(table: str) -> str:
    columns = ", ".join(f"{n} {SPARK_TYPE.get(k, k)}" for n, k in COLUMNS[table].items())
    return f"{columns}, {META}"


def silver_row(table: str, offset: int, **values: Any) -> dict[str, Any]:
    names = [*COLUMNS[table], *(field.split()[0] for field in META.split(", "))]
    row: dict[str, Any] = dict.fromkeys(names)
    row.update(
        cdc_op="c",
        source_commit_lsn=f"lsn-{offset}",
        source_change_lsn="1",
        source_event_serial_no=1,
        is_deleted=False,
        kafka_partition=0,
        kafka_offset=offset,
        kafka_timestamp=NOW,
    )
    row.update(values)
    return row


def transaction(offset: int, **values: Any) -> dict[str, Any]:
    base = {
        "transaction_id": offset,
        "transaction_reference": f"ref-{offset}",
        "account_id": 7,
        "transaction_type": "DEPOSIT",
        "amount": Decimal("10.0000"),
        "currency": "USD",
        "balance_after": Decimal("10.0000"),
        "transaction_date": NOW,
        "posting_date": DAY,
        "channel": "ATM",
    }
    return silver_row("TRANSACTIONS", offset, **{**base, **values})


class DataQualityTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.spark = spark_session()

    @classmethod
    def tearDownClass(cls) -> None:
        cls.spark.stop()

    def write_silver(self, root: str, rows: dict[str, list[dict[str, Any]]]) -> None:
        for table in COLUMNS:
            frame = self.spark.createDataFrame(
                [Row(**r) for r in rows.get(table, [])], schema(table)
            )
            frame.write.parquet(f"{root}/silver/{table}/event_date={DAY}")

    def run_job(self, rows: dict[str, list[dict[str, Any]]]) -> tuple[str, dict[str, Any]]:
        root = tempfile.mkdtemp()
        self.write_silver(root, rows)
        metrics = process(
            self.spark,
            f"{root}/silver",
            f"{root}/clean",
            f"{root}/quarantine",
            f"{root}/dq",
            DAY,
        )
        return root, metrics

    def ids(self, root: str, layer: str, table: str = "TRANSACTIONS") -> set[int]:
        path = f"{root}/{layer}/{table}/event_date={DAY}"
        return {r["transaction_id"] for r in self.spark.read.parquet(path).collect()}

    def test_dedup_cleansing_and_every_rule(self) -> None:
        account = silver_row("ACCOUNTS", 1, account_id=7, customer_id=1, current_balance=Decimal(0))
        account.update(
            account_number="x", account_type="SAVINGS", currency="USD", status="ACTIVE",
            credit_limit=Decimal(0), opened_at=NOW, updated_at=NOW,
        )  # fmt: skip
        customer = silver_row(
            "CUSTOMERS", 1, customer_id=1, customer_number="c", full_name="n", email="e",
            created_at=NOW, updated_at=NOW,
        )  # fmt: skip
        good = transaction(1)
        redelivered = {**good, "kafka_offset": 99}
        update = {**good, "cdc_op": "u", "source_commit_lsn": "later", "kafka_offset": 100}
        bad = {
            10: transaction(10, amount=Decimal(0)),
            11: transaction(11, amount=Decimal("-5.0000")),  # a deposit must be positive
            12: transaction(12, currency="ZZZ"),
            13: transaction(13, transaction_date=NOW + dt.timedelta(days=2)),
            14: transaction(14, account_id=999),
            15: transaction(15, channel=None),
            16: transaction(16, posting_date=DAY - dt.timedelta(days=1)),
            17: transaction(17, transaction_type="TRANSFER_CR"),  # no transfer_id
            18: transaction(18, transaction_date=dt.datetime(1999, 1, 1, tzinfo=dt.UTC)),
            19: transaction(19, transaction_type="TRANSFER_CR", transfer_id=555),
            21: transaction(21, transaction_type="REVERSAL", reversal_of_transaction_id=556),
        }
        messy = transaction(20, currency=" usd ", channel=" ATM ", transaction_reference=" r ")

        root, metrics = self.run_job(
            {
                "CUSTOMERS": [customer],
                "ACCOUNTS": [account],
                "TRANSACTIONS": [good, redelivered, update, messy, *bad.values()],
            }
        )

        self.assertEqual(self.ids(root, "clean"), {1, 20})
        self.assertEqual(self.ids(root, "quarantine"), set(bad))
        clean = self.spark.read.parquet(f"{root}/clean/TRANSACTIONS/event_date={DAY}")
        self.assertEqual(clean.where("transaction_id = 1").count(), 2)  # create and update kept
        cleaned = clean.where("transaction_id = 20").first()
        self.assertEqual((cleaned["currency"], cleaned["channel"]), ("USD", "ATM"))
        self.assertEqual(cleaned["transaction_reference"], " r ")  # keys are kept as they are

        quarantined = self.spark.read.parquet(f"{root}/quarantine/TRANSACTIONS/event_date={DAY}")
        errors = {r["transaction_id"]: set(r["dq_errors"]) for r in quarantined.collect()}
        self.assertIn("amount is zero", errors[10])
        self.assertIn("amount sign does not match type", errors[11])
        self.assertIn("currency not ISO 4217", errors[12])
        self.assertIn("transaction_date out of range", errors[13])
        self.assertIn("account_id not found in ACCOUNTS", errors[14])
        self.assertIn("channel required", errors[15])
        self.assertIn("posting_date is not the transaction date", errors[16])
        self.assertIn("transfer leg without transfer_id", errors[17])
        self.assertIn("transaction_date out of range", errors[18])
        self.assertIn("transfer_id not found in TRANSFERS", errors[19])
        self.assertIn("reversal_of_transaction_id not found in TRANSACTIONS", errors[21])

        stats = metrics["TRANSACTIONS"]
        self.assertEqual(stats["received"], 4 + len(bad))
        self.assertEqual(stats["duplicates_removed"], 1)
        self.assertEqual((stats["accepted"], stats["rejected"]), (3, len(bad)))
        self.assertEqual(metrics["ACCOUNTS"]["rejected"], 0)
        written = json.loads(Path(f"{root}/dq/event_date={DAY}/dq.json").read_text("utf-8"))
        self.assertEqual(written["tables"]["TRANSACTIONS"]["rejected"], len(bad))
        self.assertTrue(written["run_id"])
        self.assertEqual(written["failed_tables"], ["TRANSACTIONS"])  # 9 of 12 rejected

    def test_a_nullable_enum_accepts_null_and_rejects_other_values(self) -> None:
        def customer(customer_id: int, rating: str | None) -> dict[str, Any]:
            return silver_row(
                "CUSTOMERS", customer_id, customer_id=customer_id, customer_number="c",
                full_name="n", email="e", created_at=NOW, updated_at=NOW, risk_rating=rating,
            )  # fmt: skip

        root, metrics = self.run_job(
            {"CUSTOMERS": [customer(1, None), customer(2, "HIGH"), customer(3, "SEVERE")]}
        )

        quarantined = self.spark.read.parquet(f"{root}/quarantine/CUSTOMERS/event_date={DAY}")
        errors = {r["customer_id"]: set(r["dq_errors"]) for r in quarantined.collect()}
        self.assertEqual(errors, {3: {"risk_rating not allowed"}})
        stats = metrics["CUSTOMERS"]
        self.assertEqual((stats["accepted"], stats["rejected"]), (2, 1))

    def test_a_day_written_before_an_added_column_can_be_rerun(self) -> None:
        root = tempfile.mkdtemp()
        self.write_silver(root, {})
        old = silver_row(
            "CUSTOMERS", 1, customer_id=1, customer_number="c", full_name="n", email="e",
            created_at=NOW, updated_at=NOW,
        )  # fmt: skip
        del old["risk_rating"]
        fields = [f for f in schema("CUSTOMERS").split(", ") if not f.startswith("risk_rating ")]
        self.spark.createDataFrame([Row(**old)], ", ".join(fields)).write.mode("overwrite").parquet(
            f"{root}/silver/CUSTOMERS/event_date={DAY}"
        )

        metrics = process(
            self.spark, f"{root}/silver", f"{root}/c", f"{root}/q", f"{root}/m", DAY
        )  # fmt: skip

        self.assertEqual(metrics["CUSTOMERS"]["accepted"], 1)
        clean = self.spark.read.parquet(f"{root}/c/CUSTOMERS/event_date={DAY}").first()
        self.assertIsNone(clean["risk_rating"])

    def test_threshold(self) -> None:
        metrics = {
            "A": {"accepted": 95, "rejected": 5},
            "B": {"accepted": 94, "rejected": 6},
            "C": {"accepted": 0, "rejected": 0},
            "D": {"accepted": 949_999, "rejected": 50_001},
        }
        self.assertEqual(over_threshold(metrics, 5.0), ["B", "D"])

    def test_missing_silver_day_fails(self) -> None:
        root = tempfile.mkdtemp()
        self.write_silver(root, {})
        with self.assertRaises(Exception):  # noqa: B017 - Spark's path error type
            process(
                self.spark, f"{root}/silver", f"{root}/c", f"{root}/q", f"{root}/m",
                DAY + dt.timedelta(days=1),
            )  # fmt: skip

    def test_failed_rewrite_removes_the_old_verdict(self) -> None:
        root = tempfile.mkdtemp()
        self.write_silver(root, {})
        verdict = Path(f"{root}/m/event_date={DAY}/dq.json")
        verdict.parent.mkdir(parents=True)
        verdict.write_text('{"failed_tables": []}', encoding="utf-8")
        Path(f"{root}/c").write_text("a file, so writing Clean fails", encoding="utf-8")
        with self.assertRaises(Exception):  # noqa: B017 - Spark's write error type
            process(self.spark, f"{root}/silver", f"{root}/c", f"{root}/q", f"{root}/m", DAY)
        self.assertFalse(verdict.exists())
        self.assertFalse(verdict.with_name("quality.lock").exists())  # released after a failure

    def test_second_run_for_a_day_is_refused(self) -> None:
        root = tempfile.mkdtemp()
        verdict = Path(f"{root}/m/event_date={DAY}/dq.json")
        verdict.parent.mkdir(parents=True)
        verdict.write_text("{}", encoding="utf-8")
        lock = verdict.with_name("quality.lock")
        lock.touch()
        with self.assertRaisesRegex(RuntimeError, "already running"):
            process(self.spark, f"{root}/silver", f"{root}/c", f"{root}/q", f"{root}/m", DAY)
        self.assertTrue(lock.exists())  # the other run keeps its lock
        self.assertTrue(verdict.exists())  # and nothing was touched


if __name__ == "__main__":
    unittest.main()
