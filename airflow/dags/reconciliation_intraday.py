"""Layers 1 and 2 for the day so far, every 30 minutes (R-9.4, R-10.4).

Both stop 10 minutes before the run, so CDC capture and the Bronze trigger have had time to
deliver what was committed.
"""

from __future__ import annotations

from datetime import timedelta

from airflow.sdk import DAG
from airflow.timetables.interval import CronDataIntervalTimetable

from common import DATA, DEFAULTS, START, python_job

# the instant 10 minutes before the end of the interval, and its date
UNTIL = "{{ (data_interval_end - macros.timedelta(minutes=10)).isoformat() }}"
DAY = "{{ (data_interval_end - macros.timedelta(minutes=10)).strftime('%Y-%m-%d') }}"
# the midnight run therefore checks the previous date up to 23:50; the last 10 minutes of a day
# are covered by the daily pipeline's full-day layers 1 and 2

with DAG(
    dag_id="reconciliation_intraday",
    schedule=CronDataIntervalTimetable("*/30 * * * *", timezone="UTC"),
    start_date=START,
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(minutes=25),
    default_args={**DEFAULTS, "retries": 0},  # a failure is a finding, not a flake
    tags=["reconciliation"],
) as dag:
    python_job("reconcile_layer1", "reconciliation.cli", f"--date {DAY} --until {UNTIL}")
    python_job(
        "reconcile_layer2",
        "reconciliation.layers_cli",
        f"--layer 2 --date {DAY} --until {UNTIL} --data {DATA}",
    )
