"""Consumer lag, connector state and schema drift every 5 minutes (R-20.1, Task 25)."""

from __future__ import annotations

from datetime import timedelta

from airflow.sdk import DAG

from common import DEFAULTS, START, alert_on_dag_failure, python_job

with DAG(
    dag_id="monitoring_pipeline",
    schedule="*/5 * * * *",
    start_date=START,
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(minutes=4),
    on_failure_callback=alert_on_dag_failure,
    default_args={**DEFAULTS, "retries": 3},
    tags=["monitoring"],
) as dag:
    collect = python_job("collect_metrics", "monitoring.collect")
    drift = python_job("check_schema_drift", "monitoring.schema_drift")
