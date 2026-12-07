# 0005. CDC event contract: topics, keys, money encoding and latency settings

- Status: Accepted
- Date: 2026-12-03
- Deciders: Salman Tariq
- Amends: Task 4 (topic names, `tasks.max`, `poll.interval.ms`)

## Context
Every downstream component (Bronze landing, reconciliation, Kafka Streams fraud rules, dbt) reads
the Debezium topics, so their names, keys and value encoding are a contract. Task 4 was written for
Debezium 1.x (topics `banking.dbo.<TABLE>`, `tasks.max = 4`). The project runs Debezium 3.7.1,
where SQL Server topics include the database name and one task captures one database.
R-2.4 requires a change to reach Kafka within 1 second; with SQL Server's default CDC capture job
(`pollinginterval = 5` s) the measured commit-to-Kafka latency was 1-5 s.

## Decision
1. **Topics:** `banking.BankingDB.dbo.<TABLE>` for the five tables (Debezium 3.x default naming, no
   rename transform). Also `banking` (schema changes), `banking.schema-history` (internal) and
   `__debezium-heartbeat.banking` (every 10 s).
2. **Keys:** the table primary key (Avro). Ordering is guaranteed per row, not per account;
   consumers that need per-account order (fraud velocity rules) re-key by `account_id`, and Silver
   orders by `source.commit_lsn`, `source.change_lsn`, `source.event_serial_no`.
3. **Values:** standard Debezium envelope (`before`, `after`, `source`, `op`, `ts_ms`)
   in Avro via Schema Registry. Money (`DECIMAL(19,4)`) uses `decimal.handling.mode = precise`:
   Avro `bytes` with logical type `decimal(19,4)`, never a float (AGENTS.md rule 1).
4. **Deletes:** an `op = d` event with the full `before` image, followed by a tombstone
   (`tombstones.on.delete = true`). Downstream converts deletes into soft deletes (rule 9).
5. **Topic settings (created by Connect):** 3 partitions, `cleanup.policy = delete`,
   `retention.ms = 604800000` (7 days, R-3.2), replication factor 1 locally (3 with
   `min.insync.replicas = 2` in production).
6. **Latency:** CDC capture job `pollinginterval = 0` (continuous log scan, set in
   `sql/source/040_cdc.sql`) and Debezium `poll.interval.ms = 100`. `tasks.max = 1`, because the
   SQL Server connector runs one task per database.
7. **Transaction metadata (R-2.6):** every streamed change (`op` = `c`, `u`, `d`) carries `source.commit_lsn`, the SQL Server
   transaction identifier shared by all rows of one transaction, and `source.ts_ms`, the commit time.
   `provide.transaction.metadata` (BEGIN/END events on `banking.transaction`) is **off**: in Debezium
   3.7.1, a task restarted while its offset is inside a transaction fails with a
   `NullPointerException` on the next change ([debezium/dbz#2995](https://github.com/debezium/dbz/issues/2995),
   fix [debezium#8386](https://github.com/debezium/debezium/pull/8386) unmerged on 2026-12-03). It
   happened here once during deployment and again in 2 deliberate restart-then-write rounds;
   with the setting off, 6 of 6 such rounds passed. Turn it back on in the
   Debezium upgrade that ships the fix, if per-transaction event counts are needed.
   **Snapshot rows (`op = r`) are the exception:** `source.commit_lsn` is the log position at which
   the snapshot was taken, shared by every row, `source.change_lsn` is null and `source.ts_ms` is the
   snapshot read time. Consumers must not treat any of them as the row's original transaction, and
   order snapshot rows before streamed changes of the same key.
8. **Failure policy:** `errors.tolerance = none`. A source connector cannot route failures to a
   dead-letter topic; for a ledger, stopping loudly is better than silently skipping a change.

## Consequences
- **Accepted exception to R-2.4:** the requirement sets 1 s for every change; on this host p95 is
  0.7-1.3 s. Task 4 stays open until it is re-measured on a faster disk.
- Downstream code addresses topics by the names above. A rename would need a coordinated change.
- Measured on the Docker Desktop host (60-change runs): commit-to-Kafka p50 ~0.4 s, p95 0.7-1.3 s.
  The tail is bounded by the host's disk flush latency (~240 ms per commit), not by configuration.
- Continuous log scanning did not change idle CPU on the local host; revisit on shared servers.
- Kafka topics hold raw PII (synthetic in this project). Masking happens at Bronze ingestion in
  non-prod (ADR-0004), so topic access must be restricted like the source database.
