"""Read the Parquet lake for reconciliation, without Spark."""

from __future__ import annotations

import json
from datetime import UTC, datetime
from pathlib import Path

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.dataset as ds

from banking_cdc.reconciliation.layer3 import Row, version_of


def _dataset(folder: Path) -> ds.Dataset | None:
    """The Parquet files of one partition, or None when the stage never wrote it."""
    return ds.dataset(folder, format="parquet") if folder.is_dir() else None


def committed_files(root: Path) -> list[str] | None:
    """Files in the streaming sink's commit log, relative to ``root``; None if there is no log.

    A failed micro-batch can leave files behind. Spark readers ignore them, so this must too.
    """
    log = root / "_spark_metadata"
    if not log.is_dir():
        return None
    batches = {int(p.name.split(".")[0]): p for p in log.iterdir() if p.name[0].isdigit()}
    compacted = max((n for n, p in batches.items() if p.suffix == ".compact"), default=-1)
    files: dict[str, None] = {}
    for number in sorted(n for n in batches if n >= compacted):
        for line in batches[number].read_text(encoding="utf-8").splitlines()[1:]:
            entry = json.loads(line)
            path = entry["path"][entry["path"].index("table_name=") :]
            if entry["action"] == "delete":
                files.pop(path, None)
            else:
                files[path] = None
    return list(files)


def _bronze(root: Path, table: str, day: str) -> ds.Dataset | None:
    """The committed Bronze files of one table and date that still exist."""
    folder = f"table_name={table}/event_date={day}/"
    committed = committed_files(root)
    if committed is None:
        return _dataset(root / folder)
    paths = [str(root / name) for name in committed if name.startswith(folder)]
    paths = [path for path in paths if Path(path).is_file()]  # a lost file shows up as missing
    return ds.dataset(paths, format="parquet") if paths else None


def bronze_offsets(
    root: Path, table: str, day: str, before: datetime | None = None
) -> dict[int, list[int]]:
    """Kafka offsets landed for one table and date, by partition (tombstones included).

    ``before`` keeps only records stamped earlier, to match a Kafka read that stopped there.
    """
    data = _bronze(root, table, day)
    offsets: dict[int, list[int]] = {}
    if data is not None:
        cut = None
        if before is not None:  # Bronze stores UTC instants as timestamps without a zone
            stop = before.astimezone(UTC).replace(tzinfo=None)
            cut = pc.field("kafka_timestamp") < pa.scalar(stop, type=pa.timestamp("ns"))
        rows = data.to_table(columns=["partition", "offset"], filter=cut).to_pydict()
        for partition, offset in zip(rows["partition"], rows["offset"], strict=True):
            offsets.setdefault(partition, []).append(offset)
    return offsets


def bronze_event_count(root: Path, table: str, day: str) -> int:
    """Distinct change events in Bronze: rows with a value (a tombstone has none)."""
    data = _bronze(root, table, day)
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
    try:  # quality removes the report while it rewrites a day
        tables = json.loads(report.read_text(encoding="utf-8"))["tables"]
    except FileNotFoundError:
        return None
    return int(tables[table]["duplicates_removed"])


def clean_rows(root: Path, table: str, day: str, key: str, *, has_money: bool) -> dict[int, Row]:
    """The newest Clean version of each key, with amount and currency where the table has them."""
    data = _dataset(root / table / f"event_date={day}")
    if data is None:
        return {}
    money = ["amount", "currency"] if has_money else []
    columns = [key, "source_commit_lsn", "source_change_lsn", "source_event_serial_no", *money]
    newest: dict[int, Row] = {}
    for row in data.to_table(columns=columns).to_pylist():
        version = version_of(
            row["source_commit_lsn"], row["source_change_lsn"], row["source_event_serial_no"]
        )
        if row[key] not in newest or version >= newest[row[key]].version:
            value = (row["amount"], row["currency"]) if has_money else None
            newest[row[key]] = Row(version, value)
    return newest
