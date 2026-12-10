"""The staging DDL, the loader columns and the merge statement must agree."""

from __future__ import annotations

import re
from pathlib import Path

from banking_cdc.silver.columns import COLUMNS, EPOCH_DAYS, EPOCH_MILLIS, PRIMARY_KEY
from banking_cdc.warehouse.staging import (
    HISTORY_TABLE,
    METADATA,
    columns,
    history_sql,
    merge_sql,
    stage_table,
)

DDL = (Path(__file__).parents[2] / "sql" / "warehouse" / "040_staging.sql").read_text(
    encoding="utf-8"
)
SQL_TYPE = {
    "bigint": "BIGINT",
    "string": "TEXT",
    "decimal(19,4)": "NUMERIC(19,4)",
    EPOCH_MILLIS: "TIMESTAMPTZ",
    EPOCH_DAYS: "DATE",
}


def ddl_columns(table: str) -> dict[str, str]:
    body = re.search(
        rf"CREATE TABLE IF NOT EXISTS {re.escape(stage_table(table))} \((.*?)\n\);", DDL, re.DOTALL
    )
    assert body, table
    found = {}
    for line in filter(None, map(str.strip, body.group(1).splitlines())):
        name, definition = line.rstrip(",").split(None, 1)
        found[name] = definition
    return found


def test_staging_tables_have_every_silver_column_with_its_type() -> None:
    for table, spec in COLUMNS.items():
        found = ddl_columns(table)
        for name, kind in spec.items():
            assert found[name].startswith(SQL_TYPE[kind]), (table, name)


def test_staging_tables_keep_the_metadata_and_audit_columns() -> None:
    for table in COLUMNS:
        found = ddl_columns(table)
        assert set(METADATA) <= set(found), table
        assert {"dw_insert_ts", "dw_update_ts"} <= set(found), table
        assert set(found) == {*columns(table), "dw_insert_ts", "dw_update_ts"}, table


def test_primary_key_is_declared_on_the_business_key() -> None:
    for table, key in PRIMARY_KEY.items():
        assert "PRIMARY KEY" in ddl_columns(table)[key], table


def test_lsn_columns_use_byte_order_collation() -> None:
    for table in COLUMNS:
        found = ddl_columns(table)
        assert 'COLLATE "C"' in found["source_commit_lsn"], table
        assert 'COLLATE "C"' in found["source_change_lsn"], table


def test_merge_ignores_older_or_equal_events() -> None:
    sql = merge_sql("ACCOUNTS")
    assert sql.startswith("INSERT INTO staging.stg_accounts AS s (")
    assert "ON CONFLICT (account_id) DO UPDATE SET" in sql
    assert "dw_update_ts = now()" in sql
    assert "dw_insert_ts" not in sql  # kept from the first insert
    assert "WHERE (s.source_commit_lsn, coalesce(s.source_change_lsn, ''), " in sql
    assert ") < (EXCLUDED.source_commit_lsn, " in sql  # strict: a replay changes nothing
    assert "account_id = EXCLUDED.account_id" not in sql  # the key is never rewritten
    assert "current_balance = EXCLUDED.current_balance" in sql


def test_customer_history_matches_the_load_columns_and_only_adds() -> None:
    body = re.search(rf"CREATE TABLE IF NOT EXISTS {HISTORY_TABLE} \((.*?)\n\);", DDL, re.DOTALL)
    assert body
    declared = re.findall(r"^    ([a-z_]+) +[A-Z]", body.group(1), re.MULTILINE)
    assert declared == [*columns("CUSTOMERS"), "dw_insert_ts"]
    assert history_sql().endswith("ON CONFLICT DO NOTHING")
    assert "UPDATE" not in history_sql()
