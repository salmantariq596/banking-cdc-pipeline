"""One day from Bronze to the reconciled warehouse (R-6.5, R-8.1, R-11.5, R-12.5).

The run for a date starts at the following midnight UTC; ``ds`` is the date being processed.
"""

from __future__ import annotations

from datetime import timedelta

from airflow.sdk import DAG
from airflow.timetables.interval import CronDataIntervalTimetable

from common import DATA, DEFAULTS, START, alert_on_dag_failure, dbt_job, python_job, spark_job

# The fraud models run in fraud_batch_analysis (02:00), after this DAG's 2-hour timeout, so the two
# never run dbt together, and a fraud-model defect cannot stop the day's reconciliation.
FRAUD = "fct_fraud_analysis fraud_runs account_risk_scores"
AS_OF = "--vars '{as_of_date: {{ ds }}}'"

with DAG(
    dag_id="daily_cdc_pipeline",
    schedule=CronDataIntervalTimetable("0 0 * * *", timezone="UTC"),
    start_date=START,
    catchup=False,
    max_active_runs=1,  # the Spark jobs and dbt rewrite shared tables
    dagrun_timeout=timedelta(hours=2),
    on_failure_callback=alert_on_dag_failure,
    default_args=DEFAULTS,
    tags=["pipeline"],
) as dag:
    check_source = python_job("check_source", "monitoring.source")
    mark_refresh = python_job("mark_refresh", "monitoring.refresh", "--date {{ ds }}")
    spark_cdc = spark_job("spark_cdc", "silver/cdc_processor.py", "--date {{ ds }}")
    # Fails, and so stops everything after it, when more than 10 % of a table is rejected.
    spark_dq = spark_job(
        "spark_dq", "quality/data_quality.py", "--date {{ ds }} --max-rejected-pct 10"
    )
    spark_load = spark_job("spark_load", "warehouse/load_staging.py", "--date {{ ds }}")
    dbt_staging = dbt_job("dbt_staging", "build --select staging holidays")
    dbt_dims = dbt_job("dbt_dims", "run --select int_customer_scd2 'dim_*'")
    dbt_facts = dbt_job(
        "dbt_facts", f"run --select 'fct_*' reconciliation --exclude {FRAUD} {AS_OF}"
    )
    dbt_test = dbt_job("dbt_test", f"test --exclude staging {FRAUD} {AS_OF}")
    layer2 = python_job(
        "reconcile_layer2",
        "reconciliation.layers_cli",
        f"--layer 2 --date {{{{ ds }}}} --data {DATA}",
    )
    layer3 = python_job(
        "reconcile_layer3",
        "reconciliation.layers_cli",
        f"--layer 3 --date {{{{ ds }}}} --data {DATA}",
    )
    layer1 = python_job("reconcile_layer1", "reconciliation.cli", "--date {{ ds }}")
    layer4 = python_job(
        "reconcile_layer4", "reconciliation.layers_cli", "--layer 4 --date {{ ds }}"
    )

    check_source >> mark_refresh >> spark_cdc >> spark_dq >> spark_load >> dbt_staging
    dbt_staging >> dbt_dims >> dbt_facts >> dbt_test >> [layer1, layer2, layer3, layer4]
