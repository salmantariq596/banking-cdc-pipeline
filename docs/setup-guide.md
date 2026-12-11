# Setup guide

## Prerequisites

- Docker Desktop with at least 8 GB of memory for the core stack (Airflow adds 3 GB, so close
  other containers or raise it), and about 20 GB of free disk.
- Python 3.11 or 3.12, GNU Make and Git. On Windows use Git Bash.
- Free ports: 1433, 9092, 8081, 8083, 5432, and for the optional services 8080 (Airflow), 3000
  (Grafana), 9090 (Prometheus).

## Install

```bash
git clone https://github.com/salmantariq596/banking-cdc-pipeline.git
cd banking-cdc-pipeline
cp .env.example .env     # replace every CHANGE_ME value; use letters and digits for passwords
make setup               # virtualenv, dev tools, pre-commit hooks
make up                  # core services; waits until they are healthy
make db-init             # source schema, procedures, CDC, logins
make seed                # synthetic customers, accounts and history
make connector-deploy    # Debezium snapshot and streaming
make connector-status    # should say RUNNING
```

Bronze lands events under the date Kafka received them, so the dates to process are the UTC dates
you see in `data/bronze/table_name=*/event_date=*` (not a fixed example date). A fresh install may
span two dates if it crosses UTC midnight; process every one.

1. Wait for the initial snapshot: `docker logs banking-kafka-connect 2>&1 | grep -i "snapshot completed"`
   must show a line for the connector.
2. Start continuous landing: `make bronze` (leave it running; use one Bronze query per checkpoint,
   never two). The daily DAG does not start it. For a one-off drain instead, run
   `make bronze ARGS=--once`.
3. After a UTC day has ended, run these for each date, oldest first (an account must be in Silver
   before the transactions that use it), and again for any date whose Bronze data changed later.
   Reruns outside Airflow leave no refresh marker (see the runbook); for fraud analysis prefer the
   `daily_cdc_pipeline` DAG:

```bash
make silver DATE=YYYY-MM-DD
make quality DATE=YYYY-MM-DD
make stage DATE=YYYY-MM-DD
make dbt ARGS="build --vars '{as_of_date: YYYY-MM-DD}'"   # balances up to that date
make reconcile-l1 DATE=YYYY-MM-DD
make reconcile LAYER=2 DATE=YYYY-MM-DD   # then LAYER=3 and LAYER=4; they need a finished UTC day
```

Optional services:

```bash
make airflow             # Airflow (builds a large image the first time); see guides/orchestration.md
make up-monitoring       # Prometheus, kafka-exporter, Grafana; see guides/observability.md
make fraud               # real-time fraud rules; see guides/fraud-detection.md
make masking             # PII-masked topic copies; see guides/pii-masking.md
```

## Configuration

| Setting | Where |
|---|---|
| Simulator rate and length | `make simulate TPS=100 DURATION=60` |
| Passwords, ports (`AIRFLOW_PORT`, `GRAFANA_PORT`), alert channels | `.env` (documented in `.env.example`) |
| Spark memory | the `mem_limit` and `--driver-memory` of each Spark service in the compose file |

## Troubleshooting

| Symptom | Cause and fix |
|---|---|
| `port is already allocated` | Another program uses the port. Stop it, or for Airflow and Grafana set `AIRFLOW_PORT` or `GRAFANA_PORT` in `.env`. |
| Kafka errors such as `UNKNOWN_LEADER_EPOCH` or timeouts right after a start | The broker is still loading. Wait a few minutes and retry. |
| Containers killed, jobs fail with exit 137 | Out of memory. Raise Docker's limit or stop services you do not need. |
| `Set X in .env` from compose | A required secret is missing; compare `.env` with `.env.example`. |
| `Unable to clear output directory` from Spark | The lake folder belongs to a different user than the job. Jobs run as uid 1000. |
| Reconciliation says INCOMPLETE | A job for that date has not run, or Kafka or the lake could not be read. The audit table says which. |
| Slow first start | Images are large. The first `make up` and `make airflow` download several GB. |

Stop everything with `make down` (keeps data) or `make clean` (deletes volumes).
