# 0017. Orchestration, monitoring jobs and batch fraud analysis

- Status: Proposed
- Date: 2026-12-11
- Amends: Tasks 21, 22, 23, 24

## Context
Task 21 asks for Airflow with CeleryExecutor and Redis, which competes with Spark and SQL Server
for memory (design review B19). Task 24 asks for PySpark with GraphFrames and an `UPDATE` of
`dim_account`, which dbt rebuilds on every run.

## Decisions
1. **One Airflow 3.2 container with LocalExecutor**, with its own metadata database and login.
   Its image holds the jobs: PySpark and the package in one virtualenv, dbt in another. Tasks are
   processes; the container has no access to the Docker socket.
2. **Settings come from environment variables**, the same ones the jobs already read, instead of
   Airflow connections and variables.
3. **Dates come from the data interval** (`ds`), never from the clock.
4. **Airflow 3 removed task SLAs**; the daily run has a 2-hour `dagrun_timeout` and a failure
   callback that uses the reconciliation alert channels.
5. **The 90% acceptance gate** is the quality job's own `--max-rejected-pct 10`: it fails, and
   nothing after it runs. No branching operator.
6. **Task order** is staging, dimensions, facts, tests: facts need the dimensions, so they cannot
   run in parallel as Task 22 draws them.
7. **Batch fraud patterns are SQL** in `fct_fraud_analysis`, tested with dbt unit tests. Scores are
   exposed by the `account_risk_scores` view instead of a column on `dim_account`.
8. Monitoring samples consumer lag and connector state; reconciliation layers 1 and 2 run every
   30 minutes in their own DAG.
9. **The container runs as uid 1000**, the user of the Spark image, because the lake folders on
   the host belong to that user and Spark must replace partitions in them.

## Consequences
- Batch fraud is not distributed processing (R-14.1). At this volume one PostgreSQL query is
  enough; a much larger one would move it to Spark.
- Risk weights and thresholds are illustrative and not calibrated against labelled fraud.
- Bronze must be running for a day's data to exist; the daily DAG does not start it.
