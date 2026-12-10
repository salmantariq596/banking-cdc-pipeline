"""Newest-event selection and the quality gate (run in the Spark image: make test-spark)."""

from __future__ import annotations

import datetime as dt
import json
import tempfile
import unittest
from decimal import Decimal
from pathlib import Path

try:
    from pyspark.sql import SparkSession
except ImportError as error:  # the host has no Spark
    raise unittest.SkipTest("pyspark is not installed") from error

from banking_cdc.warehouse.load_staging import check_quality_gate, latest_per_key

DAY = dt.date(2026, 1, 15)
SCHEMA = (
    "account_id long, current_balance decimal(19,4), cdc_op string, source_commit_lsn string, "
    "source_change_lsn string, source_event_serial_no long, source_committed_at timestamp, "
    "is_deleted boolean, deleted_at timestamp, customer_id long, account_number string, "
    "account_type string, currency string, credit_limit decimal(19,4), status string, "
    "opened_at timestamp, updated_at timestamp"
)


def event(
    account_id: int, balance: str, commit: str, change: str | None, serial: int | None, op: str
) -> tuple[object, ...]:
    return (
        account_id, Decimal(balance), op, commit, change, serial, None,
        op == "d", None, 1, "acct", "CURRENT", "USD", Decimal("0"), "ACTIVE", None, None,
    )  # fmt: skip


class LatestPerKeyTest(unittest.TestCase):
    spark: SparkSession

    @classmethod
    def setUpClass(cls) -> None:
        cls.spark = (
            SparkSession.builder.master("local[1]")
            .config("spark.sql.shuffle.partitions", "1")
            .getOrCreate()
        )

    @classmethod
    def tearDownClass(cls) -> None:
        cls.spark.stop()

    def test_newest_event_wins_and_snapshot_rows_come_first(self) -> None:
        events = self.spark.createDataFrame(
            [
                event(1, "10", "0000002a:00000010:0001", None, None, "r"),  # snapshot
                event(1, "20", "0000002a:00000010:0001", "0000002a:00000010:0002", 1, "u"),
                event(1, "30", "0000002b:00000001:0001", "0000002b:00000001:0002", 1, "u"),
                event(1, "25", "0000002a:00000030:0001", "0000002a:00000030:0002", 1, "u"),
                event(2, "5", "0000002a:00000010:0001", None, None, "r"),
                event(3, "7", "0000002a:00000010:0001", "0000002a:00000010:0002", 1, "u"),
                event(3, "7", "0000002a:00000010:0001", "0000002a:00000010:0002", 2, "d"),
            ],
            SCHEMA,
        )
        rows = {r.account_id: r for r in latest_per_key("ACCOUNTS", events).collect()}
        self.assertEqual(len(rows), 3)
        self.assertEqual(rows[1].current_balance, Decimal("30.0000"))  # highest commit LSN
        self.assertEqual(rows[2].cdc_op, "r")  # a lone snapshot row survives
        self.assertTrue(rows[3].is_deleted)  # same LSNs, higher serial: the delete is newest

    def test_output_columns_are_the_staging_load_columns(self) -> None:
        events = self.spark.createDataFrame(
            [event(1, "10", "0000002a:00000010:0001", None, None, "r")], SCHEMA
        )
        names = latest_per_key("ACCOUNTS", events).columns
        self.assertNotIn("kafka_offset", names)
        self.assertEqual(names[0], "account_id")
        self.assertEqual(names[-1], "deleted_at")


class QualityGateTest(unittest.TestCase):
    def metrics(self, directory: str, content: dict[str, object] | None) -> None:
        if content is not None:
            folder = Path(directory) / f"event_date={DAY}"
            folder.mkdir()
            (folder / "dq.json").write_text(json.dumps(content), encoding="utf-8")

    def test_passed_day_is_accepted(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            self.metrics(directory, {"failed_tables": [], "tables": {}})
            check_quality_gate(directory, DAY)

    def test_verdict_identifies_the_quality_run(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            self.metrics(directory, {"run_id": "abc", "failed_tables": []})
            self.assertEqual(check_quality_gate(directory, DAY), "abc")

    def test_failed_day_is_refused(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            self.metrics(directory, {"failed_tables": ["ACCOUNTS"], "tables": {}})
            with self.assertRaisesRegex(ValueError, "ACCOUNTS"):
                check_quality_gate(directory, DAY)

    def test_missing_metrics_are_refused(self) -> None:
        with (
            tempfile.TemporaryDirectory() as directory,
            self.assertRaisesRegex(ValueError, "make quality"),
        ):
            check_quality_gate(directory, DAY)


if __name__ == "__main__":
    unittest.main()
