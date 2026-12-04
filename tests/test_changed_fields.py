"""Unit tests for changed-field calculation on UPDATE events."""

from src.event_parser import compute_changed_fields


def test_compute_changed_fields_detects_modified_keys() -> None:
    before = {"customer_id": "C101", "email": "old@example.com", "phone": "+1-555-0101", "city": "Seattle"}
    after = {"customer_id": "C101", "email": "new@example.com", "phone": "+1-555-0101", "city": "Portland"}

    changed = compute_changed_fields(before, after)
    assert changed == {
        "city": {"before": "Seattle", "after": "Portland"},
        "email": {"before": "old@example.com", "after": "new@example.com"},
    }


def test_compute_changed_fields_handles_missing_dicts() -> None:
    assert compute_changed_fields(None, {"a": 1}) == {}
    assert compute_changed_fields({"a": 1}, None) == {}
    assert compute_changed_fields(None, None) == {}


def test_compute_changed_fields_handles_added_or_removed_keys() -> None:
    before = {"a": 1, "b": 2}
    after = {"a": 1, "c": 3}
    assert compute_changed_fields(before, after) == {
        "b": {"before": 2, "after": None},
        "c": {"before": None, "after": 3},
    }
