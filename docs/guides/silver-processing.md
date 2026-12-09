# Silver processing (Bronze to typed change events)

A Spark batch job turns one day of Bronze into one typed Parquet dataset per table:
`data/silver/<TABLE>/event_date=<DATE>/`.

```bash
make silver DATE=2026-12-03   # DATE is the Bronze event_date (UTC date the record reached Kafka)
make test-spark               # transformation tests, inside the Spark image
```

## What a row is

One row per change event, **not** the current state of a record. Duplicates from at-least-once
delivery are kept; deduplication and data-quality rules are Task 10.

- Source columns with real types: money `decimal(19,4)`, UTC timestamps, dates. Columns masked in
  Bronze are pseudonym strings, including `date_of_birth`.
- `cdc_op` (`r`, `c`, `u`, `d`), `cdc_ts_ms`, `source_commit_lsn`, `source_change_lsn`,
  `source_event_serial_no`, `source_committed_at`.
- `is_deleted`, `deleted_at`: a delete keeps the row's last image.
- `kafka_partition`, `kafka_offset`, `kafka_timestamp`, `processed_at`.

For snapshot rows (`r`), the LSN and commit time describe the snapshot, not the original
transaction ([ADR-0005](../adr/0005-cdc-event-contract.md)).

## Behaviour

- A rerun replaces that date's partitions. `processed_at` is the only value that changes.
- The job stops, before writing anything, on an unknown operation, an unknown or absent column, a missing
  primary key or a value that cannot be cast. A new source column must be added to
  `src/banking_cdc/silver/columns.py` (and reviewed for masking). Dates from before the column
  existed would then be refused as lacking it; handle that when the first column is added.
- If the job dies while writing, some tables have new output and others still have the previous
  run's, `_SUCCESS` included. Rerun the date and use it only after the job exits successfully.
- A date with no Bronze data is an error. A date that Bronze is still writing gives a partial
  result: run it again later.
- Bronze is read from its root so that files of failed streaming batches are ignored.

## Verified (2026-12-09, Docker Desktop, 4 CPUs, 6 GB)

- 423,873 events (2026-12-03): operations per table, one row per Kafka offset and transaction
  amount totals per currency match an independent read of Bronze.
- **Throughput target not met:** 216 s for that day including Spark startup, about 2,000 events per
  second against 10,000 in Task 9.
