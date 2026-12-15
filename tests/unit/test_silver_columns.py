"""Silver's column list must track the source DDL and the masking rules."""

from __future__ import annotations

import re
from pathlib import Path

from banking_cdc.bronze.masking import SAFE_COLUMNS
from banking_cdc.silver.columns import COLUMNS, EPOCH_DAYS, EPOCH_MILLIS, MONEY, PRIMARY_KEY

DDL = Path(__file__).parents[2] / "sql" / "source" / "020_tables.sql"
TYPES = {
    "BIGINT": "bigint",
    "VARCHAR": "string",
    "NVARCHAR": "string",
    "CHAR": "string",
    "DECIMAL(19,4)": MONEY,
    "DATETIME2(3)": EPOCH_MILLIS,
    "DATE": EPOCH_DAYS,
}


def source_columns() -> dict[str, dict[str, str]]:
    tables: dict[str, dict[str, str]] = {}
    pattern = r"CREATE TABLE dbo\.(\w+) \((.*?)\n\s*CONSTRAINT PK_"
    for table, body in re.findall(pattern, DDL.read_text(encoding="utf-8"), re.DOTALL):
        found = re.findall(r"^\s+([a-z_]+)\s+([A-Z0-9]+(?:\([0-9,]+\))?)", body, re.MULTILINE)
        tables[table] = {
            name: TYPES[kind if kind in TYPES else kind.split("(")[0]] for name, kind in found
        }
    return tables


def test_columns_match_the_source_ddl_with_masked_columns_as_strings() -> None:
    expected = {
        table: {
            name: kind if name in SAFE_COLUMNS[table] else "string"
            for name, kind in columns.items()
        }
        for table, columns in source_columns().items()
    }

    assert {table: dict(columns) for table, columns in COLUMNS.items()} == expected


def test_primary_keys_are_the_first_column() -> None:
    assert dict(PRIMARY_KEY) == {table: next(iter(columns)) for table, columns in COLUMNS.items()}


def test_an_added_column_may_be_missing_only_up_to_its_cutover_day() -> None:
    import datetime as dt

    from banking_cdc.silver.columns import MAY_BE_MISSING_THROUGH, required_columns

    cutover = MAY_BE_MISSING_THROUGH["CUSTOMERS"]["risk_rating"]
    assert "risk_rating" not in required_columns("CUSTOMERS", cutover)
    assert "risk_rating" in required_columns("CUSTOMERS", cutover + dt.timedelta(days=1))
    assert required_columns("ACCOUNTS", cutover) == list(COLUMNS["ACCOUNTS"])
    for table, allowed in MAY_BE_MISSING_THROUGH.items():
        assert set(allowed) <= set(COLUMNS[table]), table
