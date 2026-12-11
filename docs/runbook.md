# Runbook

Commands run from the repository root. Alerts arrive through the channels in
[guides/reconciliation.md](guides/reconciliation.md); every result is also in the
`reconciliation.*` and `monitoring.*` tables and on the Grafana dashboards.

## Operations

| Task | How |
|---|---|
| Start, stop | `make up`, `make down` (keeps data), `make clean` (deletes volumes) |
| Restart one service | `docker compose --env-file .env -f infra/docker/docker-compose.yml restart <service>` |
| Connector status or redeploy | `make connector-status`, `make connector-deploy` |
| Rerun a day | `make silver`, `make quality`, `make stage` for the date, then `make dbt`, then `make reconcile` for layers 2, 3 and 4. All steps are idempotent. |
| Add Kafka partitions | Not supported for CDC topics: it changes key placement. Plan partitions before the first snapshot. |
| Scale Spark | Raise `--master local[N]` and `--driver-memory` in the Spark services or the DAG, within Docker's memory. |

## What to watch

| Signal | Where | Healthy |
|---|---|---|
| Connector state | Grafana "CDC pipeline", `monitoring.connector_status` | RUNNING |
| Consumer lag | Grafana, Prometheus `kafka_consumergroup_lag` | under 10,000 |
| Reconciliation | Grafana "Reconciliation", `reconciliation.vw_latest_rec_status` | all PASS |
| Daily pipeline | Airflow UI, `daily_cdc_pipeline` | last run green |

## Incidents

**CDC lag grows.** Check the connector (`make connector-status`) and the consuming app
(`docker logs banking-fraud-detection`). If the connector is PAUSED or FAILED, read its trace in
Kafka Connect, fix the cause, restart the task. Lag clears by itself once consumers catch up.

**Reconciliation fails.** Open the failing row in `reconciliation.rec_exceptions`; its details name
the table, partition and missing offsets or the amounts that differ. Layer 1 compares the source with Kafka: investigate the connector and the source
change (is the event missing, altered or late?) before anything downstream. Layer 2 compares Kafka with
Bronze: a missing offset means Bronze did not land it. Recovering Bronze means moving `data/bronze`
and `data/checkpoints/bronze` aside together (never one of them), which replays every offset Kafka
still retains; older Bronze history stays in the moved folder and must be kept. Do it only with the
maintainer's agreement. Layer 3
means a Spark job or the staging load did not finish: rerun the day. Layer 4 means balances disagree
with transactions: do not publish; find the account in `gold.rec_balance_proof`.

**INCOMPLETE.** A check could not read its inputs. Run the missing job for that date and rerun the
layer. An INCOMPLETE result is never a pass.

**Daily pipeline fails.** The run stops at the failed task. The quality job fails by design when more
than 10% of a table is rejected: look in Quarantine for the rule before overriding anything. Fix and
clear the failed task in Airflow; later tasks follow.

**Fraud analysis blocked.** `fraud_batch_analysis` waits for layers 2 to 4 to pass after the
latest refresh of the date. Fix the reconciliation failure, rerun the layers, then rerun the DAG.

**Real-time fraud down.** `make fraud` rebuilds and restarts it. Delete the container to clear local
state only if the application id changed.

## Schema change (new column in a source table)

1. Add the column in `sql/source/` as an idempotent migration and apply it with `make db-init`.
2. Create a second CDC capture instance for the table that includes the column, then switch the
   connector to it. SQL Server does not add columns to an existing capture instance.
3. Update the Silver schema, quality rules, staging DDL (`sql/warehouse/`) and dbt models.
4. Run the day end to end and reconcile.

Rollback: switch the connector back to the old capture instance and revert the warehouse DDL. This
procedure has not been exercised end to end (Task 25 is open, ADR-0020).

## Backup and recovery

The warehouse is derived data. To rebuild it: keep Bronze (the raw truth), then rerun Silver, quality,
staging and dbt for each date, and reconcile. A default dbt build creates only the latest 90 days
of `fct_daily_balances`; for a longer history set `--vars '{balance_days: N}'` (N at least the days
of history) or backfill with `--vars '{as_of_date: ...}'`, then check layer 4. To back up PostgreSQL itself use
`docker exec banking-postgres pg_dump -U <user> -d banking_dw -Fc > banking_dw.dump`, and restore
with `pg_restore`. The restore procedure was not tested.
