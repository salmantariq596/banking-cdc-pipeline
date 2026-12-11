# 0020. Incremental optimisation and schema evolution: what was built

- Status: Proposed
- Date: 2026-12-12
- Amends: Tasks 25, 26

## Task 26 (incremental processing)
Built: indexes on `gold.fct_transactions` (unique `transaction_key`, and `(date_key, account_key)`).
Measured on the 341,113 local rows with `EXPLAIN ANALYZE`: a one-date, one-account lookup went from
85-212 ms (parallel sequential scan) to 0.2 ms (index scan) once the cache was warm. The task's
1M-row benchmark and its "10x" claims were not run.

Not built, with the reason:
- **Spark watermarking**: `cdc_processor.py` is a batch job per date, not a stream, so there is no
  state for a watermark to bound. Late events are handled by the version guard in staging.
- **dbt `merge` and a 7-day predicate**: `fct_transactions` is rebuilt in full on purpose so that
  `customer_key` always matches the rebuilt SCD2 dimension (ADR-0013). The daily balance and fraud
  models are already incremental.
- **Bronze compaction (`compact_bronze.py`)**: Bronze is a Spark file sink. Layer 2 reads only the
  files in Spark's `_spark_metadata` commit log (ADR-0016), so a script that merges files outside
  Spark would make every merged offset look missing. It should be done by Spark itself (a larger
  trigger interval or `maxFilesPerTrigger`), not by a separate job.

## Task 25 (schema evolution)
Not built. A new SQL Server column does not appear in a CDC capture instance until a second capture
instance is created, and Silver, Clean, staging and `dim_customer` all name their columns. Doing it
properly means a migration procedure and changes through all of those layers; that is a design
task, not a configuration change, and it needs a running pipeline to test.

## Consequences
Tasks 25 and 26 stay open. Task 26 has a measured index improvement only.
