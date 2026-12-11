# Reconciliation

## Layer 1: source to Kafka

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

## Layers 2 to 4

Design: [ADR-0016](../adr/0016-reconciliation-layers.md). Apply the tables once with
`make warehouse-init`.

```bash
make reconcile LAYER=2 DATE=2026-12-07   # Kafka offsets vs Bronze; needs Kafka
make reconcile LAYER=3 DATE=2026-12-07   # Bronze to staging; needs silver, quality, stage for the date
make reconcile LAYER=4 DATE=2026-12-07   # balance proof; needs make dbt
```

| Layer | Fails when |
|---|---|
| 2 | a record on the topic is not in Bronze, or Bronze holds one the topic does not |
| 3 | a stage lost events, or a Clean key is missing from staging or has a different amount |
| 4 | a snapshot differs from the transaction sum, or a transfer's legs do not cancel |

## Audit trail and alerts

Every layer writes `reconciliation.rec_runs`, `rec_results` and, for anything but `PASS`,
`rec_exceptions`. `vw_latest_rec_status` shows the last result per check and business date, so a later success for another date never hides a failure.
A partial run (`--until`) is stored with its `window_end` and appears only in `vw_rec_history`,
which shows the last 30 days.

```sql
SELECT layer, table_name, check_date, status, diff_pct FROM reconciliation.vw_latest_rec_status;
```

Alerts are always logged. Set `REC_SLACK_WEBHOOK_URL`, or `REC_SMTP_HOST` and `REC_ALERT_TO`,
in `.env` to also send them. A delivery failure never changes the result of a run.
