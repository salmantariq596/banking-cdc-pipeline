"""The validation rules must track the source DDL."""

from __future__ import annotations

import re
from pathlib import Path

from banking_cdc.generator.profiles import CURRENCY_WEIGHTS
from banking_cdc.quality.spec import ENUMS, FOREIGN_KEYS, ISO_4217, REQUIRED
from banking_cdc.silver.columns import COLUMNS

DDL = (Path(__file__).parents[2] / "sql" / "source" / "020_tables.sql").read_text(encoding="utf-8")
TABLE = r"CREATE TABLE dbo\.(\w+) \((.*?)\n    \);"


def tables() -> dict[str, str]:
    return {name: body for name, body in re.findall(TABLE, DDL, re.DOTALL)}


def test_required_columns_are_the_not_null_columns() -> None:
    for table, body in tables().items():
        not_null = {
            match.group(1)
            for match in re.finditer(r"^\s+([a-z_]+)\s+\S+.*\bNOT NULL", body, re.MULTILINE)
        }
        assert REQUIRED[table] == not_null, table


def test_enums_match_the_check_constraints() -> None:
    for (table, column), values in ENUMS.items():
        pattern = rf"CK_{table}_\w+ CHECK \({column} IN \(([^)]*)\)\)"
        found = re.search(pattern, tables()[table])
        assert found, (table, column)
        assert values == set(re.findall(r"'(\w+)'", found.group(1))), (table, column)


def test_foreign_keys_exist_in_the_ddl() -> None:
    for table, keys in FOREIGN_KEYS.items():
        for column, ref_table, ref_column in keys:
            pattern = rf"FOREIGN KEY \({column}\) REFERENCES dbo\.{ref_table} \({ref_column}\)"
            assert re.search(pattern, tables()[table]), (table, column)
            assert ref_column in COLUMNS[ref_table]


def test_currency_list_holds_the_codes_in_use() -> None:
    assert set(CURRENCY_WEIGHTS) <= ISO_4217
    assert all(re.fullmatch("[A-Z]{3}", code) for code in ISO_4217)


def test_recent_codes_are_accepted() -> None:
    # XCG replaced ANG in 2025; ANG stays while accounts in it may still exist.
    assert {"XCG", "ANG", "ZWG", "SLE"} <= ISO_4217
