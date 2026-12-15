# 0021. Schema evolution is gated, not automatic

- Status: Proposed
- Date: 2026-12-12
- Amends: Task 25 (supersedes the "Not built" paragraph of ADR-0020)

## Context
Task 25 asks for a new source column to flow Bronze, Silver, staging and `dim_customer` "without
pipeline restarts". Two facts of this pipeline make that unsafe as written:

- A new column can carry PII. AGENTS.md rule 8 and ADR-0004 require PII to be masked before it
  reaches the lake. Bronze already fails closed: any column not in `SAFE_COLUMNS` is pseudonymized.
- Money and keys are typed (`DECIMAL(19,4)`, ids). A column of unknown type must not be guessed.

Silver also fails closed: `cdc_processor.check` raises on a column it does not know and on a known
column that went missing, so a drift stops the run before bad data lands.

## Decision
Evolution is a reviewed, ordered procedure, with automatic detection in front of it.

1. **Detect.** `banking_cdc.monitoring.schema_drift` compares the newest Avro schema of every
   change topic in the Schema Registry with the Silver column lists. It runs every five minutes in
   the `monitoring_pipeline` DAG and fails the run when a column appears or disappears. It needs no
   source login (the `reconciler` login cannot read column metadata, and widening it was not worth
   it) and shows what is really on the wire.
2. **Classify.** The reviewer decides whether the column is PII and its type, then changes
   `SAFE_COLUMNS` (only if it is not PII), `silver/columns.py`, `sql/warehouse/040_staging.sql`,
   the dbt staging model and any dimension that should carry it. One PR, one reviewer. The PR must
   also let Silver accept events **with and without** the new key, scoped by date: for every date
   from the day the consumer PR is deployed up to and including the cutover day, because those
   events lack the key (`cdc_processor.check` raises on a missing known column) and the daily run
   for a day happens after it ends. Keep the cutover-day allowance for as long as Bronze retains
   that partition, since a replay reads it again; drop each date's allowance only when its Bronze
   partition is gone **and** Kafka (7-day retention) and the Bronze checkpoint can no longer deliver
   events for that date, since a stopped or restarted Bronze job still writes the partition. After a rollback the old capture instance publishes events without the key again, so the
   allowance is extended through every date that can receive them (see the runbook). Unrelated
   unknown columns stay rejected.
3. **Order.** Consumers first (Bronze, Silver, staging, dbt), then the source: create the second CDC
   capture instance, then disable the old one. This is the BACKWARD direction: the new readers
   accept both old and new events. The Schema Registry therefore stays at its default
   compatibility `BACKWARD`; the task text says FORWARD, which would let old readers read new
   events, the opposite of what the ordering needs.
4. **Old files stay readable.** Silver and Clean are rewritten per day. Old Bronze and Silver
   Parquet files do not have the column; `cdc_processor.check` is the place to allow it for dates
   before the change if a replay is ever needed.

## Not done
- No automatic propagation of an unknown column. That is the point of the decision.
- `spark.sql.parquet.mergeSchema` and dbt `on_schema_change: sync_all_columns` were not set: the
  first does not apply (Silver is read per day with an explicit schema), the second would let a
  column enter a model without review.
- ~~The end-to-end exercise was not run.~~ Run on 2026-12-15, see the amendment below.

## Amendment 2026-12-15: `risk_rating` rolled out with this procedure
`CUSTOMERS.risk_rating` (`VARCHAR(10)`, `LOW`/`MEDIUM`/`HIGH`, nullable, reviewed as not PII) was
added in the order above, against the live stack:

1. Consumers: Bronze and masked-topic allow lists, `silver/columns.py` with
   `MAY_BE_MISSING_THROUGH` (events of 2026-12-15 and earlier may lack the column), a quality rule
   (a nullable enum accepts null), staging DDL plus idempotent `ALTER`s (`make warehouse-init`),
   dbt staging, the SCD2 state (a new rating starts a new version), `dim_customer` and its masked
   view. Layer 1 reconciliation now picks the capture instance that covers its window.
2. Source: `make db-init` added the column and `dbo_CUSTOMERS_v2`; the old instance is kept.
   Debezium switched by itself (no restart), the Schema Registry accepted `CUSTOMERS` version 2
   under `BACKWARD`, and `make schema-drift` passed on every table.
3. A customer created with `HIGH` reached Silver, Clean, staging and `gold.dim_customer`
   (current version, `HIGH`), and `dim_customer_masked`. The same Silver day held events with
   and without the column. dbt: 121 of 121 passed. Existing customers got no extra versions.

Still open: disabling `dbo_CUSTOMERS` after the rollback window; dropping the allowance date once
no retained data can deliver old-shape events for it.

## Consequences
Task 25 is delivered as detection plus a procedure (`docs/runbook.md`), not as automatic flow.
