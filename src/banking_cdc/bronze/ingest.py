"""Spark Structured Streaming job: CDC topics to partitioned Parquet (Task 5).

Writes ``<output>/table_name=<TABLE>/event_date=<DATE>/``. The file sink plus checkpoint gives
exactly-once output across restarts (R-4.4). The two folders belong together: the job refuses to
start if only one of them survived (see ``state.py``).

A record that cannot be decoded stops the job: a ledger change is never skipped silently.
Run it with ``make bronze`` (inside the Spark container).
"""

from __future__ import annotations

import argparse
import os
from pathlib import Path
from typing import Any

from pyspark.sql import SparkSession
from pyspark.sql import functions as F  # noqa: N812

from banking_cdc.bronze.decode import masked_key, masked_value, registry_lookup
from banking_cdc.bronze.masking import load_key
from banking_cdc.bronze.state import require_paired_state

TOPIC_PATTERN = r"banking\.BankingDB\.dbo\..*"


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", default="/data/bronze")
    parser.add_argument("--checkpoint", default="/data/checkpoints/bronze")
    parser.add_argument("--once", action="store_true", help="drain what is available, then stop")
    args = parser.parse_args()

    pii_key = load_key(os.environ.get("PII_HMAC_KEY", ""))  # fail before reading anything
    if os.environ.get("PIPELINE_ENV", "non-prod") != "non-prod":
        raise SystemExit("Only non-prod (mask at Bronze) is implemented (ADR-0004).")
    require_paired_state(Path(args.output), Path(args.checkpoint))
    bootstrap = os.environ["KAFKA_BOOTSTRAP_SERVERS"]
    registry = os.environ["SCHEMA_REGISTRY_URL"]

    spark = (
        SparkSession.builder.appName("bronze-ingestion")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )
    lookup = registry_lookup(registry)  # each Python worker gets its own cache

    def decode_value(table: str, payload: bytearray | None) -> str | None:
        return masked_value(table, None if payload is None else bytes(payload), lookup, pii_key)

    def decode_key(table: str, payload: bytearray | None) -> str | None:
        return masked_key(table, None if payload is None else bytes(payload), lookup, pii_key)

    value_udf: Any = F.udf(decode_value)
    key_udf: Any = F.udf(decode_key)

    events = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap)
        .option("subscribePattern", TOPIC_PATTERN)
        .option("startingOffsets", "earliest")  # only used when there is no checkpoint yet
        .option("failOnDataLoss", "true")
        .option("maxOffsetsPerTrigger", "100000")  # per 1-minute trigger
        .load()
        .withColumn("table_name", F.element_at(F.split("topic", r"\."), -1))
    )
    bronze = events.select(
        "topic",
        "partition",
        "offset",
        F.col("timestamp").alias("kafka_timestamp"),
        key_udf("table_name", "key").alias("key"),
        value_udf("table_name", "value").alias("value"),
        "table_name",
        F.to_date("timestamp").alias("event_date"),
    )

    writer = (
        bronze.writeStream.format("parquet")
        .option("path", args.output)
        .option("checkpointLocation", args.checkpoint)
        .partitionBy("table_name", "event_date")
        .outputMode("append")
    )
    writer = (
        writer.trigger(availableNow=True)
        if args.once
        else writer.trigger(processingTime="1 minute")
    )
    writer.start().awaitTermination()


if __name__ == "__main__":
    main()
