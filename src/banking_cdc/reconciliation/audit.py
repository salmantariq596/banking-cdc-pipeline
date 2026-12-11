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
    window_end: datetime | None = None,
) -> str:
    """Insert the run, one result per check and one exception per check that did not pass.

    ``window_end`` is set only for a partial-day run (``--until``); such a run never stands in
    for the full-day result. The caller owns the transaction, so a run is recorded whole or not
    at all.
    """
    outcome = overall(checks)
    connection.execute(
        "INSERT INTO reconciliation.rec_runs (run_id, run_type, check_date, start_time, "
        "end_time, status, window_end) VALUES (%s, %s, %s, %s, %s, %s, %s)",
        (run_id, run_type, check_date, started, ended, outcome, window_end),
    )
    results = [(run_id, c.layer, c.name, c.check_date, c.status, c.diff_pct) for c in checks]
    exceptions = [
        (run_id, c.layer, severity(c), message(c), json.dumps(dict(c.details)))
        for c in checks
        if severity(c)
    ]
    cursor = connection.cursor()
    cursor.executemany(
        "INSERT INTO reconciliation.rec_results (run_id, layer, table_name, check_date, "
        "status, diff_pct) VALUES (%s, %s, %s, %s, %s, %s)",
        results,
    )
    cursor.executemany(
        "INSERT INTO reconciliation.rec_exceptions (run_id, layer, severity, message, "
        "details) VALUES (%s, %s, %s, %s, %s)",
        exceptions,
    )
    return outcome
