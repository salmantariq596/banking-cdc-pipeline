# 0006. Layer 1 reconciliation matches individual changes, not counts

- Status: Proposed
- Date: 2026-12-07
- Deciders: Salman Tariq
- Amends: Task 6, design review B15

## Context
Task 6 compares change-table row counts with Kafka offsets. Those never match: an update has two
change-table rows but one event, and snapshot reads and tombstones have no source row. Equal counts
can also hide one lost change plus one redelivered one.

## Decision
1. A change is identified by commit LSN, change LSN, operation and primary key. Source rows are
   change-table operations 1, 2 and 4; Kafka events are `c`, `u` and `d`.
2. Both sides are windowed by UTC commit time for one date (`--until` cuts an open date short).
3. Amounts and currencies must match per change. Per-currency sums and a SHA-256 hash total are
   stored for audit.
4. Any missing, unexpected or altered change is `FAIL`, which is stricter than the 0.1% alert
   threshold of R-9.5 (AGENTS.md rule 10). Exact redeliveries are counted, not failed.
5. The result is `INCOMPLETE` unless the change table starts before the window, CDC capture has
   passed its end, and the window is within the 7-day topic retention.
6. The job reads the source as `reconciler`, which sees log positions, keys and amounts only.
7. Results are written as `recon_writer`, which can only insert into the audit table.
8. Plain `psycopg` and `confluent-kafka` replace the SQLAlchemy and kafka-python named in Task 6.

## Consequences
- The job holds one day of change identities in memory. Revisit for large volumes.
- A stopped capture job shows as `INCOMPLETE`, never as an empty `PASS`.
- Scheduling every 15 minutes (R-9.4) and alert delivery (R-9.5) arrive with Airflow and
  monitoring; until then a non-zero exit code is the alert.
