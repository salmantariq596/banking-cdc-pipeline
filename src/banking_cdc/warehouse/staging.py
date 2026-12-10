"""Staging table names and the merge statement (pure Python, no Spark).

Column names come from the Silver column map, so the staging DDL (``sql/warehouse/040_staging.sql``)
and the loader cannot drift apart unnoticed: a unit test compares them.
"""

from __future__ import annotations

from banking_cdc.silver.columns import COLUMNS, PRIMARY_KEY

# Columns the Silver processor adds that staging keeps (the Kafka coordinates stay in the lake).
METADATA = (
    "cdc_op",
    "source_commit_lsn",
    "source_change_lsn",
    "source_event_serial_no",
    "source_committed_at",
    "is_deleted",
    "deleted_at",
)


def columns(table: str) -> list[str]:
    """Columns written to ``staging.load_*``: business columns, then metadata."""
    return [*COLUMNS[table], *METADATA]


def stage_table(table: str) -> str:
    return f"staging.stg_{table.lower()}"


def load_table(table: str) -> str:
    return f"staging.load_{table.lower()}"


HISTORY_TABLE = "staging.stg_customer_history"
HISTORY_LOAD_TABLE = "staging.load_customer_history"


def history_sql() -> str:
    """Add the day's customer events that are not in the history yet (ADR-0012)."""
    cols = ", ".join(columns("CUSTOMERS"))
    return (
        f"INSERT INTO {HISTORY_TABLE} ({cols}) "  # noqa: S608
        f"SELECT {cols} FROM {HISTORY_LOAD_TABLE} ON CONFLICT DO NOTHING"
    )


def _version(alias: str) -> str:
    """Event order of ADR-0005; a snapshot row has no change LSN and sorts first."""
    return (
        f"({alias}.source_commit_lsn, coalesce({alias}.source_change_lsn, ''), "
        f"coalesce({alias}.source_event_serial_no, 0))"
    )


def merge_sql(table: str) -> str:
    """Upsert the loaded day into staging; a row is changed only by a newer event (R-18.5).

    Replaying the same events matches the stored version exactly, so nothing is updated and
    ``dw_update_ts`` stays put. Table and column names are fixed constants, not user input.
    """
    key = PRIMARY_KEY[table]
    cols = columns(table)
    updates = ", ".join(f"{c} = EXCLUDED.{c}" for c in cols if c != key)
    return (
        f"INSERT INTO {stage_table(table)} AS s ({', '.join(cols)}) "  # noqa: S608
        f"SELECT {', '.join(cols)} FROM {load_table(table)} "
        f"ON CONFLICT ({key}) DO UPDATE SET {updates}, dw_update_ts = now() "
        f"WHERE {_version('s')} < {_version('EXCLUDED')}"
    )
