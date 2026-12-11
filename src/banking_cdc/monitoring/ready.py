"""Exit 0 only when the daily pipeline finished a date: layers 2, 3 and 4 all passed for it.

The batch fraud DAG runs this first, so it never scores a date from data of an earlier refresh.
"""

from __future__ import annotations

import argparse
import logging
import os
from datetime import date
from pathlib import Path

import psycopg

from banking_cdc.config import load_env_file, required
from banking_cdc.logging_setup import configure_logging

LOG = logging.getLogger(__name__)
LAYERS = ("layer2", "layer3", "layer4")
# The latest full-day run of each layer for the date; a partial (--until) run does not count.
QUERY = (
    "SELECT DISTINCT ON (run_type) run_type, status FROM reconciliation.rec_runs "
    "WHERE check_date = %s AND window_end IS NULL AND run_type = ANY(%s) "
    "ORDER BY run_type, end_time DESC"
)


def missing(latest: dict[str, str]) -> list[str]:
    """The layers whose latest full-day run for the date is absent or did not pass."""
    return [layer for layer in LAYERS if latest.get(layer) != "PASS"]


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--date", type=date.fromisoformat, required=True)
    args = parser.parse_args()
    load_env_file(Path(".env"))
    configure_logging()
    with psycopg.connect(
        host=os.environ.get("POSTGRES_HOST", "localhost"),
        port=os.environ.get("POSTGRES_PORT", "5432"),
        dbname=required("POSTGRES_DB"),
        user="dw_transformer",
        password=required("DW_TRANSFORMER_PASSWORD"),
    ) as warehouse:
        rows = warehouse.execute(QUERY, (args.date, list(LAYERS))).fetchall()
    not_ready = missing(dict(rows))
    for layer in not_ready:
        LOG.error("%s has no passing full-day run for %s", layer, args.date)
    raise SystemExit(1 if not_ready else 0)


if __name__ == "__main__":
    main()
