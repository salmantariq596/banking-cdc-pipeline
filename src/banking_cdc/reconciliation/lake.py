"""Read the Parquet lake for reconciliation, without Spark."""

from __future__ import annotations

import json
from decimal import Decimal
from pathlib import Path

import pyarrow.compute as pc
import pyarrow.dataset as ds


def _dataset(folder: Path) -> ds.Dataset | None:
    """The Parquet files of one partition, or None when the stage never wrote it."""
    return ds.dataset(folder, format="parquet") if folder.is_dir() else None


def bronze_offsets(root: Path, table: str, day: str) -> dict[int, list[int]]:
    """Kafka offsets landed for one table and date, by partition (tombstones included)."""
    data = _dataset(root / f"table_name={table}" / f"event_date={day}")
    offsets: dict[int, list[int]] = {}
    if data is not None:
        rows = data.to_table(columns=["partition", "offset"]).to_pydict()
        for partition, offset in zip(rows["partition"], rows["offset"], strict=True):
            offsets.setdefault(partition, []).append(offset)
    return offsets


def bronze_event_count(root: Path, table: str, day: str) -> int:
    """Distinct change events in Bronze: rows with a value (a tombstone has none)."""
    data = _dataset(root / f"table_name={table}" / f"event_date={day}")
    if data is None:
        return 0
    rows = data.to_table(columns=["partition", "offset"], filter=pc.field("value").is_valid())
    pairs = rows.to_pydict()
    return len(set(zip(pairs["partition"], pairs["offset"], strict=True)))


def row_count(root: Path, table: str, day: str) -> int | None:
    """Rows a Silver, Clean or Quarantine job wrote for the date; None if it did not run."""
    data = _dataset(root / table / f"event_date={day}")
    return None if data is None else data.count_rows()


def removed_duplicates(metrics_root: Path, table: str, day: str) -> int | None:
    """The quality job's own count; None if its report for the date is absent."""
    report = metrics_root / f"event_date={day}" / "dq.json"
    if not report.is_file():
        return None
    tables = json.loads(report.read_text(encoding="utf-8"))["tables"]
    return int(tables[table]["duplicates_removed"])


def clean_rows(
    root: Path, table: str, day: str, key: str, *, has_money: bool
) -> dict[int, tuple[Decimal, str] | None]:
    """The newest Clean version of each key, with amount and currency where the table has them."""
    data = _dataset(root / table / f"event_date={day}")
    if data is None:
        return {}
    money = ["amount", "currency"] if has_money else []
    columns = [key, "source_commit_lsn", "source_change_lsn", *money]
    newest: dict[int, tuple[tuple[str, str], tuple[Decimal, str] | None]] = {}
    for row in data.to_table(columns=columns).to_pylist():
        version = (row["source_commit_lsn"], row["source_change_lsn"] or "")
        if row[key] not in newest or version >= newest[row[key]][0]:
            value = (row["amount"], row["currency"]) if has_money else None
            newest[row[key]] = (version, value)
    return {identifier: value for identifier, (_, value) in newest.items()}
