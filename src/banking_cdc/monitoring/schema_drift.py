"""Compare the columns Debezium publishes with the columns the pipeline knows (Task 25, ADR-0021).

A new source column is not allowed to flow on its own: Bronze pseudonymizes any column that is not
on its safe list, and Silver refuses events that carry an unknown column. This check gives the
early warning. It reads the newest Avro schema of every change topic from the Schema Registry, so
it needs no database login and shows exactly what is on the wire.

Exit code 1 when a published column is unknown to the pipeline or a known one is no longer sent.
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import urllib.request
from collections.abc import Mapping
from pathlib import Path
from typing import Any

from banking_cdc.bronze.masking import SAFE_COLUMNS
from banking_cdc.config import load_env_file
from banking_cdc.logging_setup import configure_logging
from banking_cdc.silver.columns import COLUMNS

LOG = logging.getLogger(__name__)
SUBJECT = "banking.BankingDB.dbo.{table}-value"


def row_columns(schema: Mapping[str, Any]) -> list[str]:
    """Field names of the record behind ``after`` in a Debezium envelope schema."""
    records: dict[str, Any] = {}

    def collect(node: Any) -> None:
        if isinstance(node, list):
            for item in node:
                collect(item)
        elif isinstance(node, dict):
            if node.get("type") == "record":
                records[node["name"]] = node
            for value in node.values():
                collect(value)

    collect(schema)
    after = next(field for field in schema["fields"] if field["name"] == "after")["type"]
    options = after if isinstance(after, list) else [after]
    for option in options:
        record = records.get(option) if isinstance(option, str) else option
        if isinstance(record, dict) and record.get("type") == "record":
            return [field["name"] for field in record["fields"]]
    raise ValueError("the envelope has no record behind 'after'")


def drift(table: str, published: list[str]) -> list[str]:
    """What differs between the published columns and the pipeline's list for one table."""
    known = set(COLUMNS[table])
    found = [
        f"{table}: new column {name!r} is published but unknown"
        for name in published
        if name not in known
    ]
    found += [
        f"{table}: column {name!r} is no longer published"
        for name in COLUMNS[table]
        if name not in published
    ]
    return found


def unclassified(table: str) -> list[str]:
    """Columns that Bronze pseudonymizes, so a reader can see which ones are masked."""
    return sorted(set(COLUMNS[table]) - SAFE_COLUMNS[table])


def latest_schema(registry: str, table: str) -> tuple[int, Mapping[str, Any]]:
    if not registry.startswith(("http://", "https://")):
        raise ValueError("SCHEMA_REGISTRY_URL must be an http(s) URL")
    url = f"{registry}/subjects/{SUBJECT.format(table=table)}/versions/latest"
    with urllib.request.urlopen(url, timeout=15) as response:  # noqa: S310 - scheme checked above
        body = json.load(response)
    return int(body["version"]), json.loads(body["schema"])


def check(registry: str) -> list[str]:
    problems: list[str] = []
    for table in COLUMNS:
        version, schema = latest_schema(registry, table)
        found = drift(table, row_columns(schema))
        LOG.info(
            "schema checked", extra={"table": table, "schema_version": version, "drift": len(found)}
        )
        problems += found
    return problems


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.parse_args()
    load_env_file(Path(".env"))
    configure_logging()
    registry = os.environ.get("SCHEMA_REGISTRY_URL", "http://localhost:8081")
    problems = check(registry)
    for problem in problems:
        LOG.error("%s", problem)
    raise SystemExit(1 if problems else 0)


if __name__ == "__main__":
    main()
