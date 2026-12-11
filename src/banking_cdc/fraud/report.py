"""Write the day's batch fraud findings to CSV (R-14.6). Account ids only, no PII."""

from __future__ import annotations

import argparse
import csv
import logging
import os
import tempfile
from collections.abc import Iterable, Sequence
from datetime import date
from pathlib import Path
from typing import Any

import psycopg

from banking_cdc.config import load_env_file, required
from banking_cdc.logging_setup import configure_logging

LOG = logging.getLogger(__name__)
COLUMNS = ("account_id", "risk_score", "confidence_level", "detected_patterns")
QUERY = (
    "SELECT a.account_id, f.risk_score, f.confidence_level, f.detected_patterns "
    "FROM gold.fct_fraud_analysis AS f "
    "INNER JOIN gold.dim_account AS a ON a.account_key = f.account_key "
    "WHERE f.as_of_date = %s ORDER BY f.risk_score DESC, a.account_id"
)


def write_report(rows: Iterable[Sequence[Any]], folder: Path, day: date) -> Path:
    """One file per run date; a rerun replaces it."""
    folder.mkdir(parents=True, exist_ok=True)
    target = folder / f"fraud_{day.isoformat()}.csv"
    # a private file per call, so two writers never share one
    handle = tempfile.NamedTemporaryFile(  # noqa: SIM115 - closed below
        "w", encoding="utf-8", newline="", dir=folder, suffix=".part", delete=False
    )
    partial = Path(handle.name)
    try:
        with handle:
            writer = csv.writer(handle, lineterminator="\n")
            writer.writerow(COLUMNS)
            writer.writerows(rows)
        partial.replace(target)  # the published file is never half written
    except BaseException:
        partial.unlink(missing_ok=True)
        raise
    return target


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--date", type=date.fromisoformat, required=True)
    parser.add_argument("--output", type=Path, default=Path("data/reports"))
    args = parser.parse_args()
    load_env_file(Path(".env"))
    configure_logging()
    with psycopg.connect(
        host=os.environ.get("POSTGRES_HOST", "localhost"),
        port=os.environ.get("POSTGRES_PORT", "5432"),
        dbname=required("POSTGRES_DB"),
        user="dw_transformer",
        password=required("DW_TRANSFORMER_PASSWORD"),
    ) as connection:
        rows = connection.execute(QUERY, (args.date,)).fetchall()
    LOG.info(
        "%d accounts flagged, report %s", len(rows), write_report(rows, args.output, args.date)
    )


if __name__ == "__main__":
    main()
