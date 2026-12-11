"""Shared pieces of the pipeline DAGs: the three kinds of job and the failure alert.

Every job runs as its own process in a separate virtualenv, with settings from the environment.
"""

from __future__ import annotations

import logging
import os
import subprocess
from datetime import UTC, datetime, timedelta
from typing import Any

from airflow.providers.standard.operators.bash import BashOperator

LOG = logging.getLogger(__name__)

PYTHON = "/opt/pipeline/venv/bin/python"
SPARK_SUBMIT = "/opt/pipeline/venv/bin/spark-submit --master local[2] --driver-memory 1g"
DBT = "/opt/dbt/venv/bin/dbt"
SOURCE = "/app/src/banking_cdc"
DATA = "/data"
START = datetime(2026, 12, 1, tzinfo=UTC)


def alert_on_failure(context: dict[str, Any]) -> None:
    """Log the failed task and send it through the reconciliation alert channels, if any."""
    instance = context["task_instance"]
    _send(f"Airflow task failed: {instance.dag_id}.{instance.task_id} run {context['run_id']}")


def alert_on_dag_failure(context: dict[str, Any]) -> None:
    """Same for a failed run as a whole, for example one that hit its timeout."""
    run = context["dag_run"]
    _send(f"Airflow run failed: {run.dag_id} run {run.run_id}")


def _send(text: str) -> None:
    LOG.error("%s", text)
    send = (
        "import os, sys\n"
        "from banking_cdc.reconciliation.rec_alerting import handlers_from_env\n"
        "for handler in handlers_from_env(os.environ):\n"
        "    try:\n"
        "        handler(sys.argv[1])\n"
        "    except Exception as error:\n"
        "        print('alert channel failed:', type(error).__name__, file=sys.stderr)\n"
    )
    try:  # arguments are passed as a list; no shell is involved
        subprocess.run([PYTHON, "-c", send, text], check=True, timeout=60)  # noqa: S603
    except (OSError, subprocess.SubprocessError) as error:
        LOG.error("alert delivery failed: %s", type(error).__name__)


DEFAULTS: dict[str, Any] = {
    "retries": 1,
    "retry_delay": timedelta(minutes=1),
    "on_failure_callback": alert_on_failure,
}


def python_job(task_id: str, module: str, arguments: str = "", **kwargs: Any) -> BashOperator:
    return BashOperator(
        task_id=task_id,
        bash_command=f"{PYTHON} -m banking_cdc.{module} {arguments}".rstrip(),
        cwd="/tmp",  # noqa: S108 - inside the container
        **kwargs,
    )


# A task that changes warehouse or lake data first records a refresh of the date. Fraud analysis
# needs layers 2 to 4 to pass after the latest one, so rerunning any such task, alone or with
# the rest, makes the date not ready until the checks pass again (banking_cdc.monitoring.ready).
MARK = f"{PYTHON} -m banking_cdc.monitoring.refresh --date {{{{ ds }}}} && "


def spark_job(task_id: str, script: str, arguments: str, **kwargs: Any) -> BashOperator:
    return BashOperator(
        task_id=task_id,
        bash_command=f"{MARK}{SPARK_SUBMIT} {SOURCE}/{script} {arguments}",
        env={"PYSPARK_PYTHON": PYTHON, **os.environ},
        cwd="/tmp",  # noqa: S108 - inside the container
        **kwargs,
    )


def dbt_job(task_id: str, command: str, mark: bool = False, **kwargs: Any) -> BashOperator:
    # one dbt invocation at a time: they would share the target directory
    return BashOperator(
        task_id=task_id,
        bash_command=f"{MARK if mark else ''}{DBT} {command}",
        cwd="/tmp",  # noqa: S108
        **kwargs,
    )
