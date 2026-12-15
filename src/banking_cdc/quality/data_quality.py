"""Spark batch job: Silver to validated, deduplicated Clean data and a Quarantine (Task 10).

For one ``event_date`` and every table it:

1. removes redelivered copies of the same change event (it keeps every distinct change, because
   history is needed downstream),
2. cleanses text (trim, upper-case currency),
3. validates the rules in ``spec.py`` and splits rows into ``<clean>/<TABLE>`` and
   ``<quarantine>/<TABLE>`` (the latter with the failed rule names),
4. writes counts to ``<metrics>/event_date=<DATE>/dq.json``.

It exits with an error when a table's rejection rate is above the threshold (R-17.6), after the
outputs are written. Run it with ``make quality DATE=...``.
"""

from __future__ import annotations

import argparse
import contextlib
import datetime as dt
import json
import logging
import uuid
from collections.abc import Iterator
from pathlib import Path
from typing import Any

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F  # noqa: N812
from pyspark.sql.window import Window

from banking_cdc.logging_setup import configure_logging
from banking_cdc.quality.spec import (
    DATE_COLUMNS,
    ENUMS,
    FOREIGN_KEYS,
    ISO_4217,
    MIN_DATE,
    REQUIRED,
    UNTRIMMED,
)
from banking_cdc.silver.cdc_processor import conform
from banking_cdc.silver.columns import COLUMNS, PRIMARY_KEY

logger = logging.getLogger("banking_cdc.quality")

_IDENTITY = ("source_commit_lsn", "source_change_lsn", "source_event_serial_no", "cdc_op")


def deduplicate(table: str, events: DataFrame) -> DataFrame:
    """Keep the first received copy of each change event (same key, LSNs and operation)."""
    window = Window.partitionBy(PRIMARY_KEY[table], *_IDENTITY).orderBy(
        "kafka_timestamp", "kafka_partition", "kafka_offset"
    )
    return (
        events.withColumn("_n", F.row_number().over(window)).where("_n = 1").drop("_n")
    )  # null LSNs of snapshot rows group together, which is what is wanted


def cleanse(table: str, events: DataFrame) -> DataFrame:
    """Trim text columns (not identifiers and keys) and upper-case the currency."""
    for name, kind in COLUMNS[table].items():
        if kind == "string" and name not in UNTRIMMED:
            events = events.withColumn(name, F.trim(F.col(name)))
    if "currency" in COLUMNS[table]:
        events = events.withColumn("currency", F.upper(F.col("currency")))
    return events


def _rules(table: str, day: dt.date) -> list[tuple[str, Column]]:
    """(name, condition that is true for a valid row). A null result counts as a failure."""
    c = F.col
    low = F.lit(MIN_DATE).cast("timestamp")
    high = F.lit(str(day + dt.timedelta(days=1))).cast("timestamp")
    rules: list[tuple[str, Column]] = []
    for name in sorted(REQUIRED[table]):
        present = c(name).isNotNull()
        if COLUMNS[table][name] == "string":
            present = present & (c(name) != "")
        rules.append((f"{name} required", present))
    for (enum_table, name), values in ENUMS.items():
        if enum_table == table:
            allowed = c(name).isin(*sorted(values))
            if name not in REQUIRED[table]:
                allowed = c(name).isNull() | allowed
            rules.append((f"{name} not allowed", allowed))
    if "currency" in COLUMNS[table]:
        rules.append(("currency not ISO 4217", c("currency").isin(*sorted(ISO_4217))))
    for name in DATE_COLUMNS[table]:
        rules.append(
            (f"{name} out of range", c(name).isNull() | ((c(name) >= low) & (c(name) < high)))
        )
    rules += _table_rules(table)
    return rules


def _table_rules(table: str) -> list[tuple[str, Column]]:
    c = F.col
    if table == "CUSTOMERS":
        return []
    if table == "ACCOUNTS":
        return [
            ("credit_limit negative", c("credit_limit") >= 0),
            (
                "credit_limit on a non-credit account",
                (c("account_type") == "CREDIT") | (c("credit_limit") == 0),
            ),
            ("balance below the credit limit", c("current_balance") >= -c("credit_limit")),
        ]
    if table == "TRANSACTIONS":
        kind = c("transaction_type")
        return [
            ("amount is zero", c("amount") != 0),
            (
                "amount sign does not match type",
                (kind.isin("DEPOSIT", "TRANSFER_CR") & (c("amount") > 0))
                | (kind.isin("WITHDRAWAL", "TRANSFER_DR") & (c("amount") < 0))
                | (kind == "REVERSAL"),
            ),
            (
                "transfer leg without transfer_id",
                ~kind.isin("TRANSFER_DR", "TRANSFER_CR") | c("transfer_id").isNotNull(),
            ),
            (
                "reversal link does not match type",
                ((kind == "REVERSAL") & c("reversal_of_transaction_id").isNotNull())
                | ((kind != "REVERSAL") & c("reversal_of_transaction_id").isNull()),
            ),
            (
                "posting_date is not the transaction date",
                c("posting_date") == F.to_date("transaction_date"),
            ),
        ]
    if table == "TRANSFERS":
        return [
            ("amount not positive", c("amount") > 0),
            ("same source and target account", c("source_account_id") != c("target_account_id")),
            (
                "completed_at before initiated_at",
                c("completed_at").isNull() | (c("completed_at") >= c("initiated_at")),
            ),
        ]
    return [("amount not positive", c("amount") > 0)]  # REVERSALS


def validate(
    table: str, events: DataFrame, references: dict[str, DataFrame], day: dt.date
) -> DataFrame:
    """Add ``dq_errors``: the names of the rules the row breaks (empty when it is valid)."""
    checks = _rules(table, day)
    for index, (column, ref_table, ref_column) in enumerate(FOREIGN_KEYS[table]):
        known = (
            references[ref_table]
            .select(F.col(ref_column).alias(f"_k{index}"))
            .distinct()
            .withColumn(f"_f{index}", F.lit(True))
        )
        events = events.join(known, F.col(column) == F.col(f"_k{index}"), "left")
        checks.append(
            (
                f"{column} not found in {ref_table}",
                F.col(column).isNull() | F.col(f"_f{index}").isNotNull(),
            )
        )
    failed = [F.when(~F.coalesce(ok, F.lit(False)), F.lit(name)) for name, ok in checks]
    helper = [name for name in events.columns if name.startswith(("_k", "_f"))]
    return events.withColumn("dq_errors", F.filter(F.array(*failed), lambda x: x.isNotNull())).drop(
        *helper
    )


def spark_session() -> SparkSession:
    return (
        SparkSession.builder.appName("data-quality")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.ansi.enabled", "true")
        .getOrCreate()
    )


@contextlib.contextmanager
def day_lock(directory: Path) -> Iterator[None]:
    """One quality run per day: two would mix their Clean files under one verdict."""
    directory.mkdir(parents=True, exist_ok=True)
    lock = directory / "quality.lock"
    try:
        lock.touch(exist_ok=False)
    except FileExistsError:
        raise RuntimeError(
            f"{lock} exists: quality is already running for this day. "
            "If no run is active, delete the file and run again."
        ) from None
    try:
        yield
    finally:
        lock.unlink(missing_ok=True)


def process(
    spark: SparkSession,
    silver: str,
    clean: str,
    quarantine: str,
    metrics_dir: str,
    day: dt.date,
    max_rejected_pct: float = 5.0,
) -> dict[str, dict[str, Any]]:
    """Validate one Silver day; returns the metrics that are also written to disk."""
    with day_lock(Path(metrics_dir) / f"event_date={day}"):
        return _process_day(spark, silver, clean, quarantine, metrics_dir, day, max_rejected_pct)


def _process_day(
    spark: SparkSession,
    silver: str,
    clean: str,
    quarantine: str,
    metrics_dir: str,
    day: dt.date,
    max_rejected_pct: float,
) -> dict[str, dict[str, Any]]:
    partition = f"event_date={day}"
    references = {table: spark.read.parquet(f"{silver}/{table}") for table in COLUMNS}
    checked: dict[str, DataFrame] = {}
    metrics: dict[str, dict[str, Any]] = {}
    for table in COLUMNS:
        events = conform(table, spark.read.parquet(f"{silver}/{table}/{partition}"))
        unique = deduplicate(table, events)
        flagged = validate(table, cleanse(table, unique), references, day).persist()
        accepted = flagged.where(F.size("dq_errors") == 0).count()
        total = flagged.count()
        by_rule = {
            row["rule"]: row["n"]
            for row in flagged.select(F.explode("dq_errors").alias("rule"))
            .groupBy("rule")
            .agg(F.count(F.lit(1)).alias("n"))
            .collect()
        }
        received = events.count()
        metrics[table] = {
            "received": received,
            "duplicates_removed": received - total,
            "accepted": accepted,
            "rejected": total - accepted,
            "acceptance_pct": round(100 * accepted / total, 4) if total else 100.0,
            "rejected_by_rule": dict(sorted(by_rule.items())),
        }
        checked[table] = flagged
    # A rerun that dies while writing must not leave the old verdict next to half-new data.
    (Path(metrics_dir) / partition / "dq.json").unlink(missing_ok=True)
    for (
        table,
        flagged,
    ) in checked.items():  # the checks above all ran; a failure while writing needs a rerun
        good = flagged.where(F.size("dq_errors") == 0).drop("dq_errors")
        bad = flagged.where(F.size("dq_errors") > 0)
        good.write.mode("overwrite").parquet(f"{clean}/{table}/{partition}")
        bad.write.mode("overwrite").parquet(f"{quarantine}/{table}/{partition}")
        flagged.unpersist()
    target = Path(metrics_dir) / partition
    report = {
        "run_id": uuid.uuid4().hex,  # lets a reader notice that the day was rewritten
        "max_rejected_pct": max_rejected_pct,
        "failed_tables": over_threshold(metrics, max_rejected_pct),
        "tables": metrics,
    }
    # write then rename: a failed write never leaves a partial dq.json with a fresh mtime
    staged = target / "dq.json.tmp"
    staged.write_text(json.dumps(report, indent=2, sort_keys=True), encoding="utf-8")
    staged.replace(target / "dq.json")
    return metrics


def over_threshold(metrics: dict[str, dict[str, Any]], max_rejected_pct: float) -> list[str]:
    """Tables whose share of rejected rows is above the limit."""
    return [
        table
        for table, m in metrics.items()
        if m["rejected"] * 100 > max_rejected_pct * (m["accepted"] + m["rejected"])
    ]


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--date", required=True, type=dt.date.fromisoformat)
    parser.add_argument("--silver", default="/data/silver")
    parser.add_argument("--clean", default="/data/clean")
    parser.add_argument("--quarantine", default="/data/quarantine")
    parser.add_argument("--metrics", default="/data/dq")
    parser.add_argument("--max-rejected-pct", type=float, default=5.0)
    args = parser.parse_args()
    configure_logging()
    spark = spark_session()
    metrics = process(
        spark,
        args.silver,
        args.clean,
        args.quarantine,
        args.metrics,
        args.date,
        args.max_rejected_pct,
    )
    for table, m in metrics.items():
        logger.info("data quality", extra={"date": args.date, "table": table, **m})
    spark.stop()
    failing = over_threshold(metrics, args.max_rejected_pct)
    if failing:
        raise SystemExit(f"Rejected more than {args.max_rejected_pct}% of rows in: {failing}")


if __name__ == "__main__":
    main()
