"""Batch fraud patterns and their report, daily at 02:00 UTC for the previous date (R-14)."""

from __future__ import annotations

from datetime import timedelta

from airflow.sdk import DAG
from airflow.timetables.interval import CronDataIntervalTimetable

from common import DATA, DEFAULTS, START, dbt_job, python_job

# The refresh marker seen before scoring must be the one seen after it.
STAMP = "--stamp-file /tmp/fraud_ready_{{ run_id }}"

with DAG(
    dag_id="fraud_batch_analysis",
    schedule=CronDataIntervalTimetable("0 2 * * *", timezone="UTC"),
    start_date=START,
    catchup=False,
    max_active_runs=1,
    default_args={**DEFAULTS, "execution_timeout": timedelta(hours=2)},
    tags=["fraud"],
) as dag:
    # Never score a date whose daily pipeline did not pass layers 2 to 4.
    ready = python_job(
        "upstream_ready", "monitoring.ready", f"--date {{{{ ds }}}} {STAMP} --record"
    )
    models = dbt_job(
        "dbt_fraud_models",
        "build --select fct_fraud_analysis fraud_runs account_risk_scores "
        "--vars '{as_of_date: {{ ds }}}'",
    )
    report = python_job(
        "generate_fraud_report", "fraud.report", f"--date {{{{ ds }}}} --output {DATA}/reports"
    )
    # The date must still be ready after scoring: a refresh that began meanwhile voids the result.
    still_ready = python_job("still_ready", "monitoring.ready", f"--date {{{{ ds }}}} {STAMP}")
    ready >> models >> still_ready >> report
