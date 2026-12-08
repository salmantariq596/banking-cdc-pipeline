# Reconciliation, layer 1: source to Kafka

Checks that every change committed in SQL Server reached the CDC topics
([ADR-0006](../adr/0006-layer1-reconciliation.md)).

## Setup (once)

Add `RECON_DB_PASSWORD` and `RECON_WRITER_PASSWORD` to `.env` (see `.env.example`), then:

```bash
make setup           # installs the new dependencies and command
make up              # recreates the databases with the new variables; data is kept
make db-init         # creates the read-only `reconciler` login
make warehouse-init  # creates the audit table and the insert-only `recon_writer` login
```

After a restart `BankingDB` can still be recovering when the container reports healthy. If
`make db-init` cannot open the database, wait and run it again.

## Run

```bash
make reconcile-l1 DATE=2026-12-06
make reconcile-l1 DATE=2026-12-07 UNTIL=2026-12-07T15:00:00+00:00   # a date still open
```

Each run adds one row per table. The command exits non-zero unless every table is `PASS`.

| Status | Meaning |
|---|---|
| `PASS` | every source change is in Kafka, nothing extra, amounts and currencies equal |
| `FAIL` | see `missing_count`, `unexpected_count`, `mismatched_count` |
| `INCOMPLETE` | the window cannot be proven: CDC capture has not reached its end (stopped, lagging, or a future date), the change table starts after it, or it began more than 7 days ago |

On an idle system capture records a position about every 5 minutes, so an `UNTIL` within the
last few minutes can be `INCOMPLETE`. Choose an earlier one.
