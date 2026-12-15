"""Clean to warehouse staging for one day (Task 11).

Run: ``spark-submit load_staging.py --date YYYY-MM-DD``.

1. checks the day's ``dq.json``: a day whose quality gate failed is not loaded;
2. keeps the newest event per key from ``<clean>/<TABLE>/event_date=<DATE>``;
3. writes that to ``staging.load_*`` over JDBC (batched, partitioned);
4. merges all five tables into ``staging.stg_*`` in one transaction (see ``staging.merge_sql``),
   and adds every customer event to ``staging.stg_customer_history``.

Events older than the stored version are ignored, so reruns and out-of-order days are safe.
Deletes arrive as rows with ``is_deleted = true`` (rule 9). No PII is logged: only counts.
"""

from __future__ import annotations

import argparse
import contextlib
import datetime as dt
import json
import logging
import os
from collections.abc import Iterator
from pathlib import Path
from typing import Any

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F  # noqa: N812

from banking_cdc.config import required
from banking_cdc.logging_setup import configure_logging
from banking_cdc.silver.cdc_processor import conform
from banking_cdc.silver.columns import COLUMNS, PRIMARY_KEY
from banking_cdc.warehouse.staging import (
    HISTORY_LOAD_TABLE,
    columns,
    history_sql,
    load_table,
    merge_sql,
)

logger = logging.getLogger("banking_cdc.warehouse")

BATCH_SIZE = 10000
PARTITIONS = 6


def check_quality_gate(metrics_dir: str, day: dt.date) -> str | None:
    """Refuse a day without a passing verdict; returns the id of the quality run that passed it."""
    path = Path(metrics_dir) / f"event_date={day}" / "dq.json"
    if not path.is_file():
        raise ValueError(f"no quality metrics for {day}: run `make quality DATE={day}` first")
    report = json.loads(path.read_text(encoding="utf-8"))
    failed = report["failed_tables"]
    if failed:
        raise ValueError(f"quality gate failed for {day}: {', '.join(failed)}; not loading")
    run_id: str | None = report.get("run_id")
    return run_id


def latest_per_key(table: str, events: DataFrame) -> DataFrame:
    """The newest event of each key, in the event order of ADR-0005 (snapshot rows come first)."""
    newest = Window.partitionBy(PRIMARY_KEY[table]).orderBy(
        F.col("source_commit_lsn").desc(),
        F.coalesce(F.col("source_change_lsn"), F.lit("")).desc(),
        F.coalesce(F.col("source_event_serial_no"), F.lit(0)).desc(),
    )
    return (
        events.withColumn("_rank", F.row_number().over(newest))
        .where("_rank = 1")
        .select(*columns(table))
    )


def spark_session() -> SparkSession:
    return (
        SparkSession.builder.appName("clean-to-staging")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.ansi.enabled", "true")
        .getOrCreate()
    )


def jdbc_settings() -> dict[str, str]:
    host = os.environ.get("POSTGRES_HOST", "postgres")
    port = os.environ.get("POSTGRES_PORT", "5432")
    return {
        # reWriteBatchedInserts turns a JDBC batch into multi-row INSERTs
        "url": f"jdbc:postgresql://{host}:{port}/{required('POSTGRES_DB')}?reWriteBatchedInserts=true",
        "user": "dw_loader",  # sql/warehouse/040_staging.sql: staging tables only
        "password": required("DW_LOADER_PASSWORD"),
        "driver": "org.postgresql.Driver",
    }


def write_scratch(rows: DataFrame, table: str, jdbc: dict[str, str]) -> None:
    """Replace the content of one scratch table."""
    (
        rows.repartition(PARTITIONS)  # numPartitions alone only ever reduces them
        .write.format("jdbc")
        .options(**jdbc)
        .option("dbtable", table)
        .option("truncate", "true")  # keep the table and its grants
        .option("batchsize", BATCH_SIZE)
        .option("numPartitions", PARTITIONS)
        .option("isolationLevel", "READ_COMMITTED")
        .mode("overwrite")
        .save()
    )


def load(spark: SparkSession, clean: str, day: dt.date, jdbc: dict[str, str]) -> dict[str, int]:
    """Fill the scratch tables: the newest event per key, and every customer event."""
    counts = {}
    for table in COLUMNS:
        events = conform(table, spark.read.parquet(f"{clean}/{table}/event_date={day}"))
        newest = latest_per_key(table, events).persist()
        counts[table] = newest.count()
        write_scratch(newest, load_table(table), jdbc)
        newest.unpersist()
        if table == "CUSTOMERS":
            write_scratch(events.select(*columns(table)), HISTORY_LOAD_TABLE, jdbc)
    return counts


@contextlib.contextmanager
def locked_connection(spark: SparkSession, jdbc: dict[str, str]) -> Iterator[Any]:
    """A connection that holds an advisory lock: the scratch tables serve one load at a time."""
    jvm: Any = spark.sparkContext._jvm  # Spark has no API to run one SQL statement
    jvm.java.lang.Class.forName(jdbc["driver"])
    connection = jvm.java.sql.DriverManager.getConnection(
        jdbc["url"], jdbc["user"], jdbc["password"]
    )
    try:
        lock = connection.createStatement().executeQuery(
            "SELECT pg_try_advisory_lock(hashtext('clean-to-staging'))"
        )
        lock.next()
        if not lock.getBoolean(1):
            raise RuntimeError("another staging load is running; try again when it has finished")
        yield connection
    finally:
        connection.close()  # also releases the lock


def merge(connection: Any) -> dict[str, int]:
    """Merge every scratch table into staging in one transaction; returns rows changed."""
    changed = {}
    try:
        connection.setAutoCommit(False)
        statement = connection.createStatement()
        for table in COLUMNS:
            changed[table] = statement.executeUpdate(merge_sql(table))
        changed["CUSTOMER_HISTORY"] = statement.executeUpdate(history_sql())
        connection.commit()
    except Exception:
        with contextlib.suppress(Exception):  # a dropped connection must not hide the cause
            connection.rollback()
        raise
    return changed


def main() -> None:
    parser = argparse.ArgumentParser(description="Load one day of Clean data into staging")
    parser.add_argument("--date", required=True, type=dt.date.fromisoformat)
    parser.add_argument("--clean", default="/data/clean")
    parser.add_argument("--metrics", default="/data/dq")
    args = parser.parse_args()
    configure_logging()
    verdict = check_quality_gate(args.metrics, args.date)
    jdbc = jdbc_settings()
    spark = spark_session()
    try:
        with locked_connection(spark, jdbc) as connection:
            loaded = load(spark, args.clean, args.date, jdbc)
            # quality removes dq.json before it rewrites Clean and adds a new id afterwards
            if check_quality_gate(args.metrics, args.date) != verdict:
                raise RuntimeError("quality was rerun while loading; run `make stage` again")
            changed = merge(connection)
    finally:
        spark.stop()
    logger.info(
        "staging loaded", extra={"date": str(args.date), "loaded": loaded, "changed": changed}
    )


if __name__ == "__main__":
    main()
