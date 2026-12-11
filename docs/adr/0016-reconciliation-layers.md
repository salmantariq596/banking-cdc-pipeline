# 0016. Reconciliation layers 2 to 4, audit trail and alerts

- Status: Proposed
- Date: 2026-12-11
- Amends: Tasks 17, 18, 19, 20

## Context
Tasks 17 and 18 compare counts, which can be equal while a lost record hides behind a duplicate.
Task 18 also compares Silver with staging, but Silver holds every change event and staging holds the
latest row per key, so those counts differ by design.

## Decisions
1. **Layer 2 compares offsets** per topic partition: records stamped on the date against Bronze
   rows of that `event_date`. A gap is reported as its offset range. An open date, or one older
   than the 7-day topic retention, is `INCOMPLETE`.
2. **Layer 3** checks Bronze events = Silver events = Clean + Quarantine + removed duplicates, and
   that every key in Clean is in staging with the same amount and currency. A stage that never ran
   is `INCOMPLETE`.
3. **Layer 4** reads `gold.rec_balance_proof` (ADR-0015).
4. **Any difference fails** (AGENTS.md rule 10), stricter than the 0.1% and 0.01% in the
   requirements. Alert severity is `CRITICAL` above 5%, otherwise `WARNING`.
5. **One audit trail**: `rec_runs`, `rec_results`, `rec_exceptions` for all four layers, plus the
   per-layer tables named in Tasks 17 and 18. `recon_writer` can only insert.
6. Layers 2 to 4 are one command, `banking-reconcile`, reading Parquet with `pyarrow`; no Spark
   job and no `kafka-python`. It reads the warehouse as `dw_transformer` for layers 3 and 4.
7. Slack and email delivery are optional and set by environment variables.

## Consequences
- Layer 2 relies on Kafka record timestamps, the same ones Bronze partitions by.
- Layer 3 holds one day of keys in memory.
- Changes made to staging by a later day do not alter the comparison for amounts, because
  transactions and transfers never change their amount.
- Scheduling (R-9.4, R-10.4, R-11.5, R-12.5) belongs to the Airflow tasks.
