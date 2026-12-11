"""Record that the warehouse is about to be refreshed for a date.

The daily pipeline runs this before it changes anything. Until layers 2 to 4 pass again after
that moment, the date is not ready for the fraud analysis (``monitoring.ready``), so a failed
rerun cannot be mistaken for the earlier good one.
"""

from __future__ import annotations

import argparse
import os
from datetime import UTC, date, datetime
from pathlib import Path
from uuid import uuid4

import psycopg

from banking_cdc.config import load_env_file, required
from banking_cdc.logging_setup import configure_logging
from banking_cdc.reconciliation.audit import record_run

RUN_TYPE = "refresh_start"


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--date", type=date.fromisoformat, required=True)
    args = parser.parse_args()
    load_env_file(Path(".env"))
    configure_logging()
    now = datetime.now(UTC)
    with psycopg.connect(
        host=os.environ.get("POSTGRES_HOST", "localhost"),
        port=os.environ.get("POSTGRES_PORT", "5432"),
        dbname=required("POSTGRES_DB"),
        user="recon_writer",
        password=required("RECON_WRITER_PASSWORD"),
    ) as warehouse:
        record_run(warehouse, uuid4(), RUN_TYPE, args.date, now, now, [])


if __name__ == "__main__":
    main()
