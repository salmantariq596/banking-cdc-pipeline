# Orchestration with Airflow

Design: [ADR-0017](../adr/0017-orchestration-and-batch-fraud.md). One container runs the
scheduler, API server and DAG processor with LocalExecutor.

## Start

```bash
# AIRFLOW_DB_PASSWORD in .env: letters and digits only (see .env.example)
make up               # recreates postgres with the new variable; data is kept
make warehouse-init   # creates Airflow's database and login
make airflow          # builds the image (large) and starts it on http://localhost:8080 (set `AIRFLOW_PORT` when 8080 is taken)
docker logs banking-airflow 2>&1 | grep -i password   # the generated admin password
```

DAGs start paused. Unpause the ones you want in the UI, or run one by hand:

```bash
docker exec banking-airflow airflow dags trigger daily_cdc_pipeline --logical-date 2026-12-07
```

Airflow needs about 3 GB. With SQL Server, Kafka, Connect and the warehouse running as well, stop
what a DAG does not use.

## DAGs

| DAG | Schedule | What it does |
|---|---|---|
| `daily_cdc_pipeline` | daily 00:00 UTC, for the previous date | source check, Silver, quality, staging load, dbt (staging, dimensions, facts, tests), reconciliation layers 2 to 4 |
| `reconciliation_intraday` | every 30 minutes | layers 1 and 2 for the day so far, stopping 10 minutes ago |
| `monitoring_pipeline` | every 5 minutes | consumer lag and connector state into `monitoring.*`; fails above 10,000 lag or when the connector is not running |
| `fraud_batch_analysis` | daily 02:00 UTC, for the previous date | `fct_fraud_analysis`, `account_risk_scores`, then `data/reports/fraud_<date>.csv` |

The daily run stops at the first failed task. The quality job fails when more than 10% of a table
is rejected, so nothing after it runs. A failed task alerts through the channels in
[reconciliation.md](reconciliation.md). Bronze must be running for a date's data to exist.

## Batch fraud patterns

Per account over the 30 days to the run date: a circular transfer A to B to C to A, more than 50
transactions in 7 days, outflow more than 5 standard deviations above its peers (same type and
currency), 10 or more distinct senders, reactivation after 90 quiet days, outflow more than 5
times its usual level, and night activity from an account that never had any. The score is the sum
of the pattern weights, capped at 100; the weights are illustrative. Thresholds are dbt variables.
