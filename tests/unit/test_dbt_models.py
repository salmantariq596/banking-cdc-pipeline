"""The dbt staging models and tests must follow the Silver columns and the quality rules."""

from __future__ import annotations

import re
from pathlib import Path

from banking_cdc.quality.spec import ENUMS, FOREIGN_KEYS, REQUIRED
from banking_cdc.silver.columns import COLUMNS, PRIMARY_KEY

STAGING = Path(__file__).parents[2] / "dbt_project" / "models" / "staging"
SCHEMA = (STAGING / "schema.yml").read_text(encoding="utf-8")


def test_each_model_lists_every_source_column() -> None:
    for table, expected in COLUMNS.items():
        name = f"stg_{table.lower()}"
        sql = (STAGING / f"{name}.sql").read_text(encoding="utf-8")
        listed = re.findall(r"^    (?:\w\.)?(\w+),$", sql, re.MULTILINE)
        if table == "REVERSALS":
            assert listed.pop(len(expected)) == "currency", "amounts travel with a currency"
        assert listed == [*expected, "is_deleted", "deleted_at"], name
        assert re.search(r"source_committed_at as source_timestamp,", sql), name
        assert re.search(r"dw_update_ts as staged_at\n", sql), name
        assert f"source('staging', '{name}')" in sql
        assert "*" not in sql


def column_tests(table: str) -> dict[str, str]:
    """The YAML under each tested column of one model."""
    model = re.split(r"(?m)^  - name: ", SCHEMA)
    block = next(b for b in model if b.startswith(f"stg_{table.lower()}\n"))
    assert "tags: [pii]" in block, table  # free text and references can hold PII too
    columns = re.split(r"(?m)^      - name: ", block)[1:]
    return dict(c.split("\n", 1) for c in columns)


def test_keys_foreign_keys_and_enums_are_tested() -> None:
    for table, key in PRIMARY_KEY.items():
        tested = column_tests(table)
        assert "data_tests: [unique, not_null]" in tested[key], table
        links = {column: (target, field) for column, target, field in FOREIGN_KEYS[table]}
        enums = {column: allowed for (name, column), allowed in ENUMS.items() if name == table}
        assert set(tested) == {key, *links, *enums}, table
        for column, (target, field) in links.items():
            wanted = f"to: ref('stg_{target.lower()}')\n                field: {field}\n"
            assert wanted in tested[column], (table, column)
        for column, allowed in enums.items():
            listed = re.search(r"values: \[(.*)\]", tested[column])
            assert listed, (table, column)
            assert set(listed.group(1).split(", ")) == allowed, (table, column)
        for column in {*links, *enums}:
            assert ("- not_null" in tested[column]) == (column in REQUIRED[table]), (table, column)
