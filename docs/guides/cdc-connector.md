# CDC connector (Debezium SQL Server)

Captures every insert, update and delete on the five core tables into Kafka. The design decisions
(topic names, keys, money encoding, latency settings) are in
[ADR-0005](../adr/0005-cdc-event-contract.md).

## Deploy

```bash
make up && make db-init      # stack and source database (CDC enabled, capture job tuned)
make seed                    # optional: data for the initial snapshot
make connector-deploy        # validate, create or update, wait until RUNNING
make connector-status        # connector and task state
```

`make connector-deploy` calls `scripts/connect/deploy-connector.sh`, which validates the config
against the installed plugin, then `PUT /connectors/banking-sqlserver-connector/config`. PUT
creates the connector or updates it in place, so re-running is safe. The config file is
[connectors/debezium-sqlserver-connector.json](../../connectors/debezium-sqlserver-connector.json).
It holds no secrets: the password is `${env:DEBEZIUM_DB_PASSWORD}`, resolved by the Connect worker.

On first deployment the connector snapshots the existing rows (`op = r`), then streams changes.
With the seeded data (about 420,000 rows) the snapshot took under 2 minutes locally.

## Inspect

```bash
# Topics and their sizes
docker exec banking-kafka kafka-topics --bootstrap-server kafka:29092 --list
docker exec banking-kafka kafka-get-offsets --bootstrap-server kafka:29092 \
  --topic banking.BankingDB.dbo.TRANSACTIONS --time -1

# Registered schemas
curl -s http://localhost:8081/subjects

# Read a few decoded events (Avro)
docker exec banking-schema-registry kafka-avro-console-consumer \
  --bootstrap-server kafka:29092 --topic banking.BankingDB.dbo.CUSTOMERS \
  --from-beginning --max-messages 3 --formatter-property schema.registry.url=http://localhost:8081
```

On Windows Git Bash, prefix `docker exec` commands with `MSYS_NO_PATHCONV=1` (the Makefile does
this for its own targets).

## Verified behaviour (2026-12-03)

| Requirement | Evidence |
|---|---|
| R-2.1-2.3 insert, update, delete | `op` = `c`, `u`, `d`; deletes are followed by a tombstone |
| R-2.4 published within 1 s | **Not fully met:** commit-to-Kafka p50 ~0.4 s, p95 0.7-1.3 s (host disk bound; ADR-0005) |
| R-2.5 before and after values | `u` events carry full `before` and `after` row images |
| R-2.6 transaction metadata | `source.commit_lsn` (transaction id) and `source.ts_ms` (commit time) on every streamed change; snapshot rows (`op = r`) do not carry them (ADR-0005). BEGIN/END events are off because of a Debezium restart bug (ADR-0005) |
| R-2.7 schema-compliant format | Avro key and value subjects for all five tables in Schema Registry |
| R-3.1 topic per table | `banking.BankingDB.dbo.<TABLE>` |
| R-3.2 7-day retention | `retention.ms = 604800000` on every CDC topic |

Snapshot counts matched topic offsets exactly for all five tables.

## Expected warnings

- `Exception caught while calling sys.sp_cdc_help_jobs ... DBO privileges are required` at
  startup. The `debezium` login is deliberately not `db_owner`; capture is unaffected.
- `NOT_LEADER_OR_FOLLOWER` / `UNKNOWN_TOPIC_OR_PARTITION` right after topics are created. The
  producer retries (idempotently) until the partition leader is elected.

## Troubleshooting

| Symptom | Check |
|---|---|
| Task `FAILED` | `make connector-status` shows the stack trace; fix, then `make connector-deploy` |
| No new events | Is SQL Server Agent running? The capture job needs it (`MSSQL_AGENT_ENABLED=true`). Debezium logs `Cannot query the status of the SQL Server Agent` only if its `VIEW SERVER PERFORMANCE STATE` grant is missing |
| High latency | `SELECT pollinginterval FROM msdb.dbo.cdc_jobs WHERE job_type = 'capture'` should be 0; `make db-init` sets it |
| Task FAILED with `NullPointerException ... "timestamp" is null` | `provide.transaction.metadata` was turned on; see ADR-0005 (debezium/dbz#2995) |
| Restart a failed task | `curl -X POST "http://localhost:8083/connectors/banking-sqlserver-connector/restart?includeTasks=true"` |

Re-snapshotting a table and resetting offsets belong in the backfill runbook (design review C8).
