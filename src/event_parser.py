"""Parser and normalizer for Debezium PostgreSQL CDC event envelopes."""

from datetime import datetime, timezone
import json
from typing import Any, Dict, Optional

from src.models import NormalizedCDCEvent, ParseResult

OP_MAP: Dict[str, str] = {
    "c": "INSERT",
    "u": "UPDATE",
    "d": "DELETE",
    "r": "SNAPSHOT",
}


def compute_changed_fields(
    before: Optional[Dict[str, Any]],
    after: Optional[Dict[str, Any]],
) -> Dict[str, Dict[str, Any]]:
    """Compute fields whose values differ between before and after row states."""
    if not isinstance(before, dict) or not isinstance(after, dict):
        return {}

    changed: Dict[str, Dict[str, Any]] = {}
    all_keys = sorted(set(before.keys()) | set(after.keys()))
    for key in all_keys:
        old_val = before.get(key)
        new_val = after.get(key)
        if old_val != new_val:
            changed[key] = {"before": old_val, "after": new_val}
    return changed


def _format_timestamp_ms(ts_ms: Any) -> str:
    """Convert epoch milliseconds to an ISO-8601 UTC timestamp string."""
    if isinstance(ts_ms, (int, float)):
        dt = datetime.fromtimestamp(ts_ms / 1000.0, tz=timezone.utc)
        return dt.isoformat()
    return datetime.now(timezone.utc).isoformat()


def _extract_customer_id(
    before: Optional[Dict[str, Any]],
    after: Optional[Dict[str, Any]],
    raw_key: Optional[bytes | str] = None,
) -> Optional[str]:
    """Extract customer_id from after, before, or the Kafka message key."""
    if isinstance(after, dict) and after.get("customer_id") is not None:
        return str(after["customer_id"])
    if isinstance(before, dict) and before.get("customer_id") is not None:
        return str(before["customer_id"])

    if raw_key:
        try:
            key_text = raw_key.decode("utf-8") if isinstance(raw_key, bytes) else raw_key
            key_obj = json.loads(key_text)
            if isinstance(key_obj, dict):
                payload = key_obj.get("payload", key_obj)
                if isinstance(payload, dict) and payload.get("customer_id") is not None:
                    return str(payload["customer_id"])
        except (UnicodeDecodeError, json.JSONDecodeError, TypeError):
            pass
    return None


def parse_debezium_message(
    raw_value: Optional[bytes | str],
    kafka_topic: str = "",
    kafka_partition: int = 0,
    kafka_offset: int = 0,
    raw_key: Optional[bytes | str] = None,
) -> ParseResult:
    """Parse a raw Kafka message into a normalized CDC event, tombstone, or error."""
    if raw_value is None:
        return ParseResult(is_tombstone=True)

    if isinstance(raw_value, bytes):
        if not raw_value.strip():
            return ParseResult(is_tombstone=True)
        try:
            text = raw_value.decode("utf-8")
        except UnicodeDecodeError as exc:
            return ParseResult(error=f"Invalid UTF-8 payload: {exc}")
    elif isinstance(raw_value, str):
        if not raw_value.strip():
            return ParseResult(is_tombstone=True)
        text = raw_value
    else:
        return ParseResult(error=f"Unsupported payload type: {type(raw_value).__name__}")

    try:
        envelope = json.loads(text)
    except json.JSONDecodeError as exc:
        return ParseResult(error=f"Malformed JSON payload: {exc}")

    if envelope is None:
        return ParseResult(is_tombstone=True)

    if not isinstance(envelope, dict):
        return ParseResult(error="Debezium payload must be a JSON object")

    # Support both unwrapped JSON (schemas.enable=false) and schema-wrapped payloads
    payload = envelope.get("payload") if "payload" in envelope and "op" not in envelope else envelope
    if payload is None:
        return ParseResult(is_tombstone=True)
    if not isinstance(payload, dict):
        return ParseResult(error="Debezium envelope payload must be a JSON object")

    op = payload.get("op")
    if op not in OP_MAP:
        return ParseResult(error=f"Unsupported or missing Debezium op: {op!r}")

    before = payload.get("before") if isinstance(payload.get("before"), dict) else None
    after = payload.get("after") if isinstance(payload.get("after"), dict) else None
    source = payload.get("source") if isinstance(payload.get("source"), dict) else {}

    schema_name = source.get("schema")
    table_name = source.get("table")
    if schema_name and table_name:
        source_table = f"{schema_name}.{table_name}"
    elif table_name:
        source_table = str(table_name)
    else:
        source_table = "unknown"

    ts_ms = payload.get("ts_ms")
    if ts_ms is None:
        ts_ms = source.get("ts_ms")

    changed_fields = compute_changed_fields(before, after) if op == "u" else {}
    customer_id = _extract_customer_id(before, after, raw_key=raw_key)

    event = NormalizedCDCEvent(
        event_id=f"{kafka_topic}:{kafka_partition}:{kafka_offset}",
        operation=OP_MAP[op],
        debezium_op=op,
        customer_id=customer_id,
        before=before,
        after=after,
        changed_fields=changed_fields,
        event_timestamp=_format_timestamp_ms(ts_ms),
        source_table=source_table,
        source_metadata=source,
        kafka_topic=kafka_topic,
        kafka_partition=kafka_partition,
        kafka_offset=kafka_offset,
    )
    return ParseResult(event=event)
