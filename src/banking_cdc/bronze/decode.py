"""Turn one Confluent-Avro CDC record into masked JSON for Bronze.

Kept free of Spark so it can be unit tested. Money stays exact: Avro decimals become JSON strings,
never floats (AGENTS.md rule 1).
"""

from __future__ import annotations

import base64
import io
import json
import urllib.request
from collections.abc import Callable
from decimal import Decimal
from typing import Any

import fastavro

from banking_cdc.bronze.masking import mask_row

_MAGIC_BYTE = 0
_HEADER_LENGTH = 5

SchemaLookup = Callable[[int], Any]


def registry_lookup(url: str) -> SchemaLookup:
    """Fetch writer schemas by id from Schema Registry, caching each one (ids are immutable)."""
    cache: dict[int, Any] = {}

    def lookup(schema_id: int) -> Any:
        if schema_id not in cache:
            endpoint = f"{url.rstrip('/')}/schemas/ids/{schema_id}"
            if not endpoint.startswith(("http://", "https://")):
                raise ValueError("Schema Registry URL must be http(s)")
            with urllib.request.urlopen(endpoint, timeout=10) as response:  # noqa: S310
                schema = json.loads(json.load(response)["schema"])
            cache[schema_id] = fastavro.parse_schema(schema)
        return cache[schema_id]

    return lookup


def decode_avro(payload: bytes, lookup: SchemaLookup) -> dict[str, Any]:
    """Decode the Confluent wire format: magic byte 0, 4-byte schema id, Avro body."""
    if len(payload) < _HEADER_LENGTH or payload[0] != _MAGIC_BYTE:
        raise ValueError("not a Confluent Avro record")
    schema = lookup(int.from_bytes(payload[1:_HEADER_LENGTH], "big"))
    record = fastavro.schemaless_reader(io.BytesIO(payload[_HEADER_LENGTH:]), schema, None)
    if not isinstance(record, dict):
        raise ValueError("expected an Avro record")
    return record


def _json_default(value: object) -> str:
    if isinstance(value, Decimal):
        return format(value, "f")
    if isinstance(value, bytes):
        return base64.b64encode(value).decode("ascii")
    raise TypeError(f"cannot serialize {type(value).__name__}")


def to_json(record: dict[str, Any]) -> str:
    return json.dumps(record, default=_json_default, separators=(",", ":"), ensure_ascii=False)


def masked_value(
    table: str, payload: bytes | None, lookup: SchemaLookup, pii_key: bytes
) -> str | None:
    """The full CDC envelope as JSON with ``before``/``after`` masked; None for a tombstone."""
    if payload is None:
        return None
    envelope = decode_avro(payload, lookup)
    for image in ("before", "after"):
        envelope[image] = mask_row(table, envelope[image], pii_key)
    return to_json(envelope)


def masked_key(
    table: str, payload: bytes | None, lookup: SchemaLookup, pii_key: bytes
) -> str | None:
    """The record key as JSON, masked by the same rules as the row it identifies."""
    if payload is None:
        return None
    row = mask_row(table, decode_avro(payload, lookup), pii_key)
    return None if row is None else to_json(row)
