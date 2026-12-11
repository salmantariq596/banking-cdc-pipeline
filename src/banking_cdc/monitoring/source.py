"""Check that the source database answers before a pipeline run starts (Task 22)."""

from __future__ import annotations

import logging
import os

import pymssql

from banking_cdc.config import required
from banking_cdc.logging_setup import configure_logging

LOG = logging.getLogger(__name__)


def main() -> None:
    configure_logging()
    connection = pymssql.connect(
        server=os.environ.get("SQL_HOST", "localhost"),
        port=os.environ.get("SQL_PORT", "1433"),
        database=os.environ.get("SQL_DATABASE", "BankingDB"),
        user=os.environ.get("RECON_DB_USER", "reconciler"),
        password=required("RECON_DB_PASSWORD"),
        login_timeout=30,
    )
    with connection.cursor() as cursor:
        cursor.execute("SELECT 1")
        cursor.fetchone()
    connection.close()
    LOG.info("source database answers")


if __name__ == "__main__":
    main()
