"""Unit tests for the JSONL EventStore and duplicate event handling."""

from pathlib import Path

from src.event_store import EventStore
from src.models import NormalizedCDCEvent


def _make_event(offset: int, op: str = "INSERT") -> NormalizedCDCEvent:
    return NormalizedCDCEvent(
        event_id=f"cdc_demo.public.customers:0:{offset}",
        operation=op,
        debezium_op="c" if op == "INSERT" else "u",
        customer_id="C101",
        before=None,
        after={"customer_id": "C101"},
        changed_fields={},
        event_timestamp="2026-12-04T00:00:00+00:00",
        source_table="public.customers",
        source_metadata={},
        kafka_topic="cdc_demo.public.customers",
        kafka_partition=0,
        kafka_offset=offset,
    )


def test_event_store_append_and_deduplication(tmp_path: Path) -> None:
    log_path = tmp_path / "cdc_events.jsonl"
    store = EventStore(log_path)

    ev1 = _make_event(offset=1)
    ev2 = _make_event(offset=2)

    assert store.append(ev1) is True
    assert store.append(ev1) is False  # duplicate in same session
    assert store.append(ev2) is True

    # Reload from disk to verify persistent deduplication
    reloaded = EventStore(log_path)
    assert reloaded.is_duplicate(ev1) is True
    assert reloaded.append(ev1) is False

    records = reloaded.read_all()
    assert len(records) == 2
    assert [r["kafka_offset"] for r in records] == [1, 2]


def test_event_store_clear(tmp_path: Path) -> None:
    log_path = tmp_path / "cdc_events.jsonl"
    store = EventStore(log_path)
    ev1 = _make_event(offset=5)
    store.append(ev1)
    assert len(store.read_all()) == 1

    store.clear()
    assert store.read_all() == []
    assert store.append(ev1) is True
