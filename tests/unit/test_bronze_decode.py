"""Confluent Avro in, masked JSON out: exact money, full envelope, no PII."""

from __future__ import annotations

import io
import json
from decimal import Decimal
from typing import Any

import fastavro
import pytest

from banking_cdc.bronze.decode import decode_avro, masked_key, masked_value, registry_lookup
from banking_cdc.bronze.masking import pseudonym

KEY = b"k" * 32
_MONEY = {"type": "bytes", "logicalType": "decimal", "precision": 19, "scale": 4}


def _envelope_schema(columns: list[dict[str, Any]]) -> Any:
    row = {"type": "record", "name": "Value", "fields": columns}
    return fastavro.parse_schema(
        {
            "type": "record",
            "name": "Envelope",
            "fields": [
                {"name": "before", "type": ["null", row]},
                {"name": "after", "type": ["null", "Value"]},
                {"name": "op", "type": "string"},
                {"name": "ts_ms", "type": "long"},
            ],
        }
    )


def _wire(schema: Any, record: dict[str, Any], schema_id: int = 7) -> bytes:
    body = io.BytesIO()
    fastavro.schemaless_writer(body, schema, record)
    return b"\x00" + schema_id.to_bytes(4, "big") + body.getvalue()


def test_money_is_an_exact_string_and_the_envelope_is_complete() -> None:
    schema = _envelope_schema(
        [{"name": "transaction_id", "type": "long"}, {"name": "amount", "type": _MONEY}]
    )
    record = {
        "before": None,
        "after": {"transaction_id": 1, "amount": Decimal("-922337203685477.5807")},
        "op": "c",
        "ts_ms": 5,
    }
    value = masked_value("TRANSACTIONS", _wire(schema, record), {7: schema}.__getitem__, KEY)
    assert value is not None
    assert json.loads(value) == {
        "before": None,
        "after": {"transaction_id": 1, "amount": "-922337203685477.5807"},
        "op": "c",
        "ts_ms": 5,
    }


def test_pii_is_masked_in_both_row_images() -> None:
    schema = _envelope_schema(
        [{"name": "customer_id", "type": "long"}, {"name": "email", "type": "string"}]
    )
    record = {
        "before": {"customer_id": 1, "email": "old@example.com"},
        "after": {"customer_id": 1, "email": "new@example.com"},
        "op": "u",
        "ts_ms": 5,
    }
    value = masked_value("CUSTOMERS", _wire(schema, record), {7: schema}.__getitem__, KEY)
    assert value is not None
    assert "example.com" not in value
    assert json.loads(value)["after"]["email"] == pseudonym("new@example.com", KEY)


def test_tombstone_has_no_value() -> None:
    assert masked_value("CUSTOMERS", None, {}.__getitem__, KEY) is None


@pytest.mark.parametrize("payload", [b"", b"\x01\x00\x00\x00\x07x", b'{"a":1}'])
def test_anything_but_confluent_avro_is_rejected(payload: bytes) -> None:
    with pytest.raises(ValueError, match="Confluent Avro"):
        decode_avro(payload, {}.__getitem__)


def test_registry_url_must_be_http() -> None:
    with pytest.raises(ValueError, match="http"):
        registry_lookup("file:///etc")(1)


def test_a_key_column_that_is_not_reviewed_is_masked() -> None:
    schema = fastavro.parse_schema(
        {"type": "record", "name": "Key", "fields": [{"name": "account_number", "type": "string"}]}
    )
    payload = _wire(schema, {"account_number": "AE070001"})
    key = masked_key("ACCOUNTS", payload, {7: schema}.__getitem__, KEY)
    assert key == json.dumps({"account_number": pseudonym("AE070001", KEY)}, separators=(",", ":"))
    assert masked_key("ACCOUNTS", None, {}.__getitem__, KEY) is None
