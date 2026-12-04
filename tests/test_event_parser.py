"""Unit tests for Debezium event parsing, normalization, tombstones, and error handling."""

import json

from src.event_parser import parse_debezium_message


def test_parse_insert_event() -> None:
    payload = {
        "before": None,
        "after": {
            "customer_id": "C101",
            "first_name": "Aarav",
            "email": "aarav@example.com",
        },
        "source": {"schema": "public", "table": "customers", "lsn": 12345},
        "op": "c",
        "ts_ms": 1700000000000,
    }
    res = parse_debezium_message(
        json.dumps(payload).encode("utf-8"),
        kafka_topic="cdc_demo.public.customers",
        kafka_partition=0,
        kafka_offset=10,
    )
    assert res.error is None
    assert res.is_tombstone is False
    assert res.event is not None
    assert res.event.operation == "INSERT"
    assert res.event.debezium_op == "c"
    assert res.event.customer_id == "C101"
    assert res.event.before is None
    assert res.event.after["email"] == "aarav@example.com"
    assert res.event.changed_fields == {}
    assert res.event.source_table == "public.customers"
    assert res.event.event_id == "cdc_demo.public.customers:0:10"


def test_parse_update_event_with_changed_fields() -> None:
    payload = {
        "before": {"customer_id": "C101", "email": "old@example.com", "city": "Seattle"},
        "after": {"customer_id": "C101", "email": "new@example.com", "city": "Seattle"},
        "source": {"schema": "public", "table": "customers"},
        "op": "u",
        "ts_ms": 1700000001000,
    }
    res = parse_debezium_message(json.dumps(payload), kafka_topic="cdc_demo.public.customers", kafka_offset=11)
    assert res.error is None
    assert res.event is not None
    assert res.event.operation == "UPDATE"
    assert res.event.changed_fields == {"email": {"before": "old@example.com", "after": "new@example.com"}}


def test_parse_delete_event() -> None:
    payload = {
        "before": {"customer_id": "C103", "email": "liam@example.com"},
        "after": None,
        "source": {"schema": "public", "table": "customers"},
        "op": "d",
        "ts_ms": 1700000002000,
    }
    res = parse_debezium_message(json.dumps(payload), kafka_topic="cdc_demo.public.customers", kafka_offset=12)
    assert res.error is None
    assert res.event is not None
    assert res.event.operation == "DELETE"
    assert res.event.customer_id == "C103"
    assert res.event.after is None
    assert res.event.before["customer_id"] == "C103"


def test_parse_snapshot_event_not_treated_as_insert() -> None:
    payload = {
        "before": None,
        "after": {"customer_id": "C102", "first_name": "Maya"},
        "source": {"schema": "public", "table": "customers", "snapshot": "true"},
        "op": "r",
        "ts_ms": 1700000003000,
    }
    res = parse_debezium_message(json.dumps(payload), kafka_topic="cdc_demo.public.customers", kafka_offset=0)
    assert res.error is None
    assert res.event is not None
    assert res.event.operation == "SNAPSHOT"
    assert res.event.debezium_op == "r"


def test_tombstone_handling() -> None:
    for raw in (None, b"", b"   ", "null"):
        res = parse_debezium_message(raw, kafka_topic="cdc_demo.public.customers", kafka_offset=13)
        assert res.is_tombstone is True
        assert res.event is None
        assert res.error is None


def test_malformed_json_does_not_crash() -> None:
    res = parse_debezium_message(b"{not-valid-json", kafka_topic="cdc_demo.public.customers", kafka_offset=14)
    assert res.is_tombstone is False
    assert res.event is None
    assert res.error is not None
    assert "Malformed JSON" in res.error


def test_missing_before_and_after_values_handled_safely() -> None:
    payload = {"op": "d", "source": {}}
    res = parse_debezium_message(
        json.dumps(payload),
        kafka_topic="cdc_demo.public.customers",
        kafka_offset=15,
        raw_key=json.dumps({"customer_id": "C199"}),
    )
    assert res.error is None
    assert res.event is not None
    assert res.event.before is None
    assert res.event.after is None
    assert res.event.customer_id == "C199"
    assert res.event.source_table == "unknown"
