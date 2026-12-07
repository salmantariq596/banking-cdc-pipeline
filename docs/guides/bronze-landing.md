# Bronze landing (CDC topics to Parquet)

A Spark Structured Streaming job copies every record of the five CDC topics into
`data/bronze/table_name=<TABLE>/event_date=<DATE>/`, masking personal data on the way
([ADR-0004](../adr/0004-pii-masking.md)).

## Run

```bash
make up && make db-init && make connector-deploy
make bronze                  # streams, one micro-batch per minute (Ctrl-C stops)
make bronze ARGS=--once      # drain what is in Kafka now, then exit
```

`PII_HMAC_KEY` must be set in `.env`. Spark runs in its own container
(`infra/docker/spark/`: PySpark 4.1.4, Java 17); no Java is needed on the host.

## Columns

| Column | Content |
|---|---|
| `topic`, `partition`, `offset` | Kafka position; unique per record |
| `kafka_timestamp` | when the record reached Kafka (UTC) |
| `key` | primary key as JSON |
| `value` | the full Debezium envelope as JSON; null for a tombstone |
| `table_name`, `event_date` | partition columns; the date comes from `kafka_timestamp` |

In `value`, decimals are strings (`"-12.5000"`), never floats. Timestamps stay as Debezium
integers; Silver converts them.

## Masking

Only the columns listed in `src/banking_cdc/bronze/masking.py` pass through. Everything else is
replaced by a keyed HMAC-SHA256 pseudonym, so a column added to the source later is masked until
it is reviewed. Caller-supplied text (`description`, `reason`, `transaction_reference`,
`transfer_reference`, `reversal_reference`) is masked because a caller can type anything into it.
Equal references still give equal pseudonyms, so uniqueness checks work; to look one up, hash it
with the same key. The opening deposit keeps its shape, `OPEN-<masked account_number>`. Link
transfer legs and reversals by their id columns, not by reference text. Kafka topics still hold the
raw values.

Known gaps (follow-ups):

- `approved_by` stays clear for audit, but the source only checks that it is not empty.
- A restart with a different `PII_HMAC_KEY` is not detected and would mix two sets of pseudonyms.
- A message's schema is not checked against its topic; only `before` and `after` are masked.

## Delivery guarantees

- The file sink and checkpoint give exactly-once output across crashes and restarts. Read the
  folder with Spark, which follows `_spark_metadata`; reading the Parquet files directly can pick
  up leftovers of a failed batch.
- **Keep `data/bronze` and `data/checkpoints/bronze` together.** Without the checkpoint, batch ids
  restart at 0 and Spark silently skips the ids already in `_spark_metadata`; without the output,
  earlier history is never rewritten. The job refuses to start in either state.
- `make clean` deletes Kafka and the databases but keeps both folders. Before running against the
  rebuilt stack, move both aside together: the new topics reuse the old offsets.
- The job stops on a record it cannot decode, and on lost Kafka data (`failOnDataLoss`). Topics
  keep 7 days, so a job that was down longer cannot resume without a decision from an operator.

## Differences from the task text

- Topics are `banking.BankingDB.dbo.*` (ADR-0005).
- A new checkpoint starts at the **earliest** offset, not `latest`: Bronze is the audit trail.
- The checkpoint lives in `data/checkpoints/bronze`.
- `value` is decoded and masked rather than a raw string cast.

## Verified (2026-12-07, Docker Desktop, 4 CPUs, 6 GB)

- Initial load of 423,880 records in 11 minutes.
- Row counts equal Kafka offsets for all five tables; no duplicate offsets.
- No unmasked PII; all amounts exact to 4 decimals.
- Killed mid-batch and restarted: counts matched Kafka again, no duplicates.
- Live runs: slowest record on disk after 71 s and 81 s. One earlier run reached 362 s (over the
  5-minute target of R-4.5); its logs were not kept, and a repeat with the same load gave 81 s.
- With free text and keys masked: drained 447,177 records in 201 s (about 2,200 per second,
  including Spark startup). Row counts and distinct offsets equal Kafka for all five tables.
- R-19.4 (1,000 events per second): met when draining a backlog in the run above, although the
  earlier 423,880-record load managed only about 640 per second (cause of the difference not
  established). **Not verified** under a sustained live load; the simulator cannot produce that rate.

## Troubleshooting

| Symptom | Check |
|---|---|
| `Permission denied` under `/data` on a Linux host | The container runs as UID 1000: `sudo chown -R 1000 data` |
| `container banking-kafka is unhealthy` on start | The healthcheck can time out on a busy host; wait and run again |
| Job exits with a data-loss error | Kafka no longer has the checkpoint's offsets (retention or a recreated topic) |
| `PII_HMAC_KEY must be at least 32 bytes` | Set a real key in `.env` |
