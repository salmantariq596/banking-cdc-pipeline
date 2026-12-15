"""Spark batch job: one day of Bronze CDC events to typed Silver Parquet (Task 9).

Writes ``<output>/<TABLE>/event_date=<DATE>/``, replacing that partition, so a rerun is safe.
Silver keeps every change event; deduplication and data quality are Task 10. Anything the job
does not understand stops it before anything is written. Run it with ``make silver DATE=...``.
"""

from __future__ import annotations

import argparse
import datetime as dt
import logging

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F  # noqa: N812

from banking_cdc.logging_setup import configure_logging
from banking_cdc.silver.columns import (
    COLUMNS,
    EPOCH_DAYS,
    EPOCH_MILLIS,
    MAY_BE_MISSING_THROUGH,
    PRIMARY_KEY,
    required_columns,
)

logger = logging.getLogger("banking_cdc.silver")

# Every field is read as text and cast explicitly, so a bad value fails instead of becoming null.
_ENVELOPE = (
    "op string, ts_ms string, before map<string,string>, after map<string,string>, "
    "source struct<ts_ms:string, commit_lsn:string, change_lsn:string, event_serial_no:string>"
)


def _typed(value: Column, kind: str) -> Column:
    if kind == EPOCH_MILLIS:
        return F.timestamp_millis(value.cast("bigint"))
    if kind == EPOCH_DAYS:
        return F.date_from_unix_date(value.cast("int"))
    return value.cast(kind)


def conform(table: str, frame: DataFrame) -> DataFrame:
    """Add, as typed nulls, columns that were added later and that files written before the
    change lack (``MAY_BE_MISSING_THROUGH``), so an old Silver or Clean day can be rerun. Any other
    missing column still fails when it is selected."""
    spark_type = {EPOCH_MILLIS: "timestamp", EPOCH_DAYS: "date"}
    for name in MAY_BE_MISSING_THROUGH.get(table, {}):
        if name not in frame.columns:
            kind = COLUMNS[table][name]
            frame = frame.withColumn(name, F.lit(None).cast(spark_type.get(kind, kind)))
    return frame


def _parsed(bronze: DataFrame) -> DataFrame:
    """Parse the envelope and pick the row image; tombstones (null value) carry nothing."""
    envelope = bronze.where(F.col("value").isNotNull()).withColumn(
        "e", F.from_json("value", _ENVELOPE)
    )
    return envelope.withColumn(
        "image", F.when(F.col("e.op") == "d", F.col("e.before")).otherwise(F.col("e.after"))
    )


def check(table: str, bronze: DataFrame, day: dt.date) -> int:
    """Count the change events of one table, raising if any of them cannot be processed."""
    known = F.array(*[F.lit(name) for name in COLUMNS[table]])
    required = F.array(*[F.lit(name) for name in required_columns(table, day)])
    unknown = F.array_except(F.map_keys("image"), known)
    # a null value is still a key; a column added later may be absent up to its cutover day
    missing = F.array_except(required, F.map_keys("image"))
    found = (
        _parsed(bronze)
        .agg(
            F.count(F.lit(1)).alias("events"),
            F.count_if(~F.coalesce(F.col("e.op").isin("c", "u", "d", "r"), F.lit(False))).alias(
                "bad_op"
            ),
            F.count_if(F.col("image").getItem(PRIMARY_KEY[table]).isNull()).alias("no_key"),
            F.array_distinct(F.flatten(F.collect_set(unknown))).alias("unknown"),
            F.array_distinct(F.flatten(F.collect_set(missing))).alias("missing"),
        )
        .first()
    )
    if found["bad_op"] or found["no_key"] or found["unknown"] or found["missing"]:
        raise ValueError(
            f"{table}: {found['bad_op']} events with an unreadable or unknown operation, "
            f"{found['no_key']} without a primary key, unknown columns {sorted(found['unknown'])}, "
            f"missing columns {sorted(found['missing'])}"
        )
    return int(found["events"])


def transform(table: str, bronze: DataFrame) -> DataFrame:
    """Flatten one table's Bronze rows into typed Silver rows."""
    deleted = F.col("e.op") == "d"
    committed_at = _typed(F.col("e.source.ts_ms"), EPOCH_MILLIS)
    return _parsed(bronze).select(
        *[
            _typed(F.col("image").getItem(name), kind).alias(name)
            for name, kind in COLUMNS[table].items()
        ],
        F.col("e.op").alias("cdc_op"),
        F.col("e.ts_ms").cast("bigint").alias("cdc_ts_ms"),
        F.col("e.source.commit_lsn").alias("source_commit_lsn"),
        F.col("e.source.change_lsn").alias("source_change_lsn"),
        F.col("e.source.event_serial_no").cast("bigint").alias("source_event_serial_no"),
        committed_at.alias("source_committed_at"),
        deleted.alias("is_deleted"),
        F.when(deleted, committed_at).alias("deleted_at"),
        F.col("partition").alias("kafka_partition"),
        F.col("offset").alias("kafka_offset"),
        "kafka_timestamp",
        F.current_timestamp().alias("processed_at"),
    )


def spark_session() -> SparkSession:
    return (
        SparkSession.builder.appName("silver-cdc-processor")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.ansi.enabled", "true")  # a failed cast raises
        .getOrCreate()
    )


def process(spark: SparkSession, bronze_path: str, output: str, date: dt.date) -> dict[str, int]:
    """Build the Silver partitions for one Bronze ``event_date``; returns events per table."""
    # Read from the root so Spark follows _spark_metadata and skips files of failed batches.
    day = spark.read.parquet(bronze_path).where(F.col("event_date") == F.lit(date))
    day = day.persist()  # read once: every table is scanned several times
    if day.isEmpty():
        raise ValueError(f"no Bronze data for {date}")
    tables = {table: day.where(F.col("table_name") == table) for table in COLUMNS}
    counts, typed = {}, {}
    for table, rows in tables.items():  # every table passes before any partition is replaced
        counts[table] = check(table, rows, date)
        typed[table] = transform(table, rows).persist()
        typed[table].count()  # runs every cast now; the write below reuses the result
    for table, silver in typed.items():
        silver.write.mode("overwrite").parquet(f"{output}/{table}/event_date={date}")
    return counts


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--date", required=True, type=dt.date.fromisoformat)
    parser.add_argument("--bronze", default="/data/bronze")
    parser.add_argument("--output", default="/data/silver")
    args = parser.parse_args()
    configure_logging()
    spark = spark_session()
    for table, events in process(spark, args.bronze, args.output, args.date).items():
        logger.info("silver written", extra={"date": args.date, "table": table, "events": events})
    spark.stop()


if __name__ == "__main__":
    main()
