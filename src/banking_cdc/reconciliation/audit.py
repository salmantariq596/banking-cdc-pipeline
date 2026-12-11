"""Record a reconciliation run in the append-only audit tables (R-9.6)."""

from __future__ import annotations

import json
from collections.abc import Sequence
from datetime import date, datetime
from typing import Any
from uuid import UUID

from banking_cdc.reconciliation.checks import Check, overall
from banking_cdc.reconciliation.rec_alerting import message, severity


def record_run(
    connection: Any,
    run_id: UUID,
    run_type: str,
    check_date: date,
    started: datetime,
    ended: datetime,
    checks: Sequence[Check],
) -> str:
    """Insert the run, one result per check and one exception per check that did not pass.

    The caller owns the transaction, so a run is recorded whole or not at all.
    """
    outcome = overall(checks)
    connection.execute(
        "INSERT INTO reconciliation.rec_runs (run_id, run_type, check_date, start_time, "
        "end_time, status) VALUES (%s, %s, %s, %s, %s, %s)",
        (run_id, run_type, check_date, started, ended, outcome),
    )
    for check in checks:
        connection.execute(
            "INSERT INTO reconciliation.rec_results (run_id, layer, table_name, check_date, "
            "status, diff_pct) VALUES (%s, %s, %s, %s, %s, %s)",
            (run_id, check.layer, check.name, check.check_date, check.status, check.diff_pct),
        )
        level = severity(check)
        if level:
            connection.execute(
                "INSERT INTO reconciliation.rec_exceptions (run_id, layer, severity, message, "
                "details) VALUES (%s, %s, %s, %s, %s)",
                (run_id, check.layer, level, message(check), json.dumps(dict(check.details))),
            )
    return outcome
