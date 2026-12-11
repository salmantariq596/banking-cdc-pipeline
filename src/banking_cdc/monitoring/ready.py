"""Exit 0 only when the daily pipeline finished a date: layers 2, 3 and 4 all passed for it.

The batch fraud DAG runs this first, so it never scores a date from data of an earlier refresh.
"""

from __future__ import annotations

import argparse
import logging
import os
from datetime import UTC, date, datetime
from pathlib import Path

import psycopg

from banking_cdc.config import load_env_file, required
from banking_cdc.logging_setup import configure_logging

LOG = logging.getLogger(__name__)
LAYERS = ("layer2", "layer3", "layer4")
# The latest full-day run of each layer for the date; a partial (--until) run does not count.
# ``refresh_start`` is recorded by the daily pipeline before it changes the warehouse.
QUERY = (
    "SELECT DISTINCT ON (run_type) run_type, status, end_time FROM reconciliation.rec_runs "
    "WHERE check_date = %s AND window_end IS NULL AND run_type = ANY(%s) "
    "ORDER BY run_type, end_time DESC"
)
NEVER = datetime.min.replace(tzinfo=UTC)


def missing(latest: dict[str, tuple[str, datetime]]) -> list[str]:
    """Layers with no passing full-day run, or one older than the latest refresh of the date."""
    refreshed = latest.get("refresh_start", ("", NEVER))[1]
    bad = []
    for layer in LAYERS:
        status, ended = latest.get(layer, ("", NEVER))
        if status != "PASS" or ended <= refreshed:
            bad.append(layer)
    return bad


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--date", type=date.fromisoformat, required=True)
    parser.add_argument(
        "--stamp-file",
        type=Path,
        help="with --record, store the latest refresh marker here; without it, require a match",
    )
    parser.add_argument("--record", action="store_true", help="start a new baseline")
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
        kinds = [*LAYERS, "refresh_start"]
        rows = warehouse.execute(QUERY, (args.date, kinds)).fetchall()
    latest = {kind: (status, ended) for kind, status, ended in rows}
    not_ready = missing(latest)
    if args.stamp_file is not None and not not_ready:
        stamp = latest.get("refresh_start", ("", NEVER))[1].isoformat()
        if args.record:  # a restart of the whole scoring run starts from what is current
            args.stamp_file.write_text(stamp, encoding="utf-8")
        elif not args.stamp_file.exists() or args.stamp_file.read_text(encoding="utf-8") != stamp:
            LOG.error("the date was refreshed, or the baseline is lost, since scoring began")
            raise SystemExit(1)
    for layer in not_ready:
        LOG.error("%s has not passed since the last refresh of %s", layer, args.date)
    raise SystemExit(1 if not_ready else 0)


if __name__ == "__main__":
    main()
