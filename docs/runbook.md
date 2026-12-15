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

Detection is automatic; propagation is deliberate (ADR-0021). `make schema-drift` (also run every
five minutes by `monitoring_pipeline`) compares the columns Debezium publishes with the Silver
column lists and exits 1 on any difference. Until the lists are updated, Bronze pseudonymizes the
new column and Silver refuses events that carry it, so nothing unreviewed lands in Clean.

1. **Review the column.** Is it PII? What is its type? PII stays masked: do not add it to
   `SAFE_COLUMNS` in `bronze/masking.py`.
2. **Change the consumers first, in one PR.** `silver/columns.py`, the quality rules, staging DDL in
   `sql/warehouse/040_staging.sql` (as `ALTER TABLE ... ADD COLUMN IF NOT EXISTS`), the dbt staging
   model and any dimension or fact that should carry it. Run `make check` and `make test-warehouse`.
   Add the column to `MAY_BE_MISSING_THROUGH` in `silver/columns.py`, so Silver accepts events
   without it up to and including that date. Bronze dates events by their Kafka timestamp, not
   the source commit, so the date must be the last UTC day on which an old-shape event can still
   be delivered: the cutover day if the connector has published every change from the old
   instance before midnight, otherwise a later day (check connector lag before choosing). Apply the staging
   change with `make warehouse-init`. Until the source changes, `make schema-drift` reports the
   column as no longer published: expected during this window.
3. **Then the source.** Add the column in `sql/source/` as an idempotent migration and apply it with
   `make db-init`. SQL Server does not add columns to an existing capture instance: create a second
   capture instance that includes the column and wait until the connector publishes the new schema
   (`make schema-drift` now passes). `sql/source/040_cdc.sql` shows the pattern for `risk_rating`:
   it adds `dbo_CUSTOMERS_v2` when the column exists and no instance captures it; Debezium
   switches by itself, no connector restart. Layer 1 reconciliation reads the instance that
   covers the window it checks. **Keep the old capture instance** until the rollback window
   has passed: disabling it deletes its change table and functions, so nothing could be switched
   back to it. Only then disable it (this deletes CDC history: the maintainer signs off first):
   `EXEC sys.sp_cdc_disable_table @source_schema = N'dbo', @source_name = N'CUSTOMERS', @capture_instance = N'dbo_CUSTOMERS';`
   (SQL Server allows two instances per table, so this is also needed before the next change,
   which needs its own block in `040_cdc.sql` with a new instance name such as `dbo_CUSTOMERS_v3`).
   A database migrated on a later day than the one in `MAY_BE_MISSING_THROUGH` must change that
   date to its own migration day before the Silver runs that follow it.
4. **Run the day end to end** and reconcile layers 1 to 4.

Rollback: do not revert the consumers while new-shape events exist. Retained Bronze events (and
every event the connector has already published) carry the key, so Silver would reject them on
the next run or replay. Keep the allowance from the consumer PR and extend it through every date that can still receive
old-shape events after the switch back (a rollback on Wednesday after a Monday cutover needs
Monday to Wednesday and everything later until the column is gone for good), and for replays of
those dates (move the `MAY_BE_MISSING_THROUGH` date forward), and
expect `dim_customer` to record a null rating for customers changed while the old instance
publishes (Silver cannot tell an absent column from a null one); the next change after switching
forward restores the value.
revert the column lists only when no retained Bronze partition contains the key. Switching the
connector back to the old capture instance stops new events carrying it, but the Schema Registry
keeps the newer schema as the latest version of the subject, so `make schema-drift` keeps
reporting the column until a newer schema version without it is registered; acknowledge it
instead of waiting for it to clear. The procedure was run end to end for `CUSTOMERS.risk_rating`
on 2026-12-15 (ADR-0021 amendment).

## Backup and recovery

The warehouse is derived data. To rebuild it: keep Bronze (the raw truth), then rerun Silver, quality,
staging and dbt for each date, and reconcile. A default dbt build creates only the latest 90 days
of `fct_daily_balances`; for a longer history set `--vars '{balance_days: N}'` (N at least the days
of history) or backfill with `--vars '{as_of_date: ...}'`, then check layer 4. To back up PostgreSQL itself use
`docker exec banking-postgres pg_dump -U <user> -d banking_dw -Fc > banking_dw.dump`, and restore
with `pg_restore --exit-on-error` into an empty database on a server that **already has the
roles** the dump names (`pg_dump` does not include roles; on a new server first run
`pg_dumpall --roles-only` from the old one, or `make warehouse-init`, then restore),  as the superuser and **without**
`--no-owner`, so that `dw_transformer`, `dw_loader` and the other roles keep owning their objects;
afterwards run `make dbt` to prove the transformer can still rebuild. The test on 2026-12-12 used
`--no-owner` to check data only, so ownership and a dbt build after restore were **not** verified.
Tested on 2026-12-12: a 180 MB
custom-format dump restored into a scratch database in a few minutes, and row counts matched for
`gold.fct_transactions` (341,113), `gold.dim_customer`, `gold.dim_account`, `staging.stg_transactions`
and `reconciliation.rec_results`. The scratch database was dropped afterwards.
