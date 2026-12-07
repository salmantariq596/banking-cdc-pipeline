# Reconciliation, layer 1: source to Kafka

Checks that every change committed in SQL Server reached the CDC topics
([ADR-0006](../adr/0006-layer1-reconciliation.md)).

## Setup (once)

Add `RECON_DB_PASSWORD` to `.env` (see `.env.example`), then:

```bash
make up              # recreates SQL Server with the new variable; data is kept
make db-init         # creates the read-only `reconciler` login
make warehouse-init  # creates reconciliation.layer1_source_to_cdc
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
| `INCOMPLETE` | the change table does not reach back to the start of the date (7-day retention, or CDC was enabled during that day) |

Topics keep 7 days, so older dates cannot be reconciled.
