"""Schema drift: reading the Debezium envelope schema and comparing it with the pipeline's lists."""

from __future__ import annotations

import json
from typing import Any

from banking_cdc.monitoring import schema_drift
from banking_cdc.silver.columns import COLUMNS


def envelope(columns: list[str]) -> dict[str, Any]:
    """A Debezium-shaped schema: the record sits inline in ``before``, ``after`` names it."""
    value = {
        "type": "record",
        "name": "Value",
        "fields": [{"name": c, "type": "string"} for c in columns],
    }
    return {
        "type": "record",
        "name": "Envelope",
        "fields": [
            {"name": "before", "type": ["null", value], "default": None},
            {"name": "after", "type": ["null", "Value"], "default": None},
            {"name": "op", "type": "string"},
        ],
    }


def test_row_columns_resolves_the_named_record() -> None:
    assert schema_drift.row_columns(envelope(["a", "b"])) == ["a", "b"]


def test_row_columns_reads_an_inline_after_record() -> None:
    schema = envelope(["a"])
    schema["fields"][1]["type"] = ["null", schema["fields"][0]["type"][1]]
    assert schema_drift.row_columns(schema) == ["a"]


def test_no_drift_when_columns_match() -> None:
    assert schema_drift.drift("CUSTOMERS", list(COLUMNS["CUSTOMERS"])) == []


def test_a_new_column_is_reported() -> None:
    found = schema_drift.drift("CUSTOMERS", [*COLUMNS["CUSTOMERS"], "risk_rating"])
    assert found == ["CUSTOMERS: new column 'risk_rating' is published but unknown"]


def test_a_dropped_column_is_reported() -> None:
    published = [c for c in COLUMNS["CUSTOMERS"] if c != "address"]
    assert schema_drift.drift("CUSTOMERS", published) == [
        "CUSTOMERS: column 'address' is no longer published"
    ]


def test_every_safe_column_is_a_silver_column() -> None:
    from banking_cdc.bronze.masking import SAFE_COLUMNS

    for table, safe in SAFE_COLUMNS.items():
        assert safe <= set(COLUMNS[table]), table


def test_check_reports_drift_per_table(monkeypatch: Any) -> None:
    def fake(registry: str, table: str) -> tuple[int, dict[str, Any]]:
        extra = ["risk_rating"] if table == "CUSTOMERS" else []
        return 2, json.loads(json.dumps(envelope([*COLUMNS[table], *extra])))

    monkeypatch.setattr(schema_drift, "latest_schema", fake)
    assert schema_drift.check("http://registry") == [
        "CUSTOMERS: new column 'risk_rating' is published but unknown"
    ]


def test_registry_url_must_be_http() -> None:
    try:
        schema_drift.latest_schema("file:///x", "CUSTOMERS")
    except ValueError:
        return
    raise AssertionError("expected ValueError")
