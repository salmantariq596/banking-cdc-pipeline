"""Batch fraud patterns and their report, daily at 02:00 UTC for the previous date (R-14)."""

from __future__ import annotations

from datetime import timedelta

from airflow.sdk import DAG
from airflow.timetables.interval import CronDataIntervalTimetable

from common import DATA, DEFAULTS, START, dbt_job, python_job

with DAG(
    dag_id="fraud_batch_analysis",
    schedule=CronDataIntervalTimetable("0 2 * * *", timezone="UTC"),
    start_date=START,
    catchup=False,
    max_active_runs=1,
    default_args={**DEFAULTS, "execution_timeout": timedelta(hours=2)},
    tags=["fraud"],
) as dag:
    models = dbt_job(
        "dbt_fraud_models",
        "build --select fct_fraud_analysis account_risk_scores --vars '{as_of_date: {{ ds }}}'",
    )
    report = python_job(
        "generate_fraud_report", "fraud.report", f"--date {{{{ ds }}}} --output {DATA}/reports"
    )
    models >> report
