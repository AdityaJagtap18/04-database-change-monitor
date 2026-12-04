"""Data models for normalized Debezium CDC events."""

from dataclasses import asdict, dataclass, field
from typing import Any, Dict, Optional


@dataclass
class NormalizedCDCEvent:
    """Normalized representation of a Debezium CDC event."""

    event_id: str
    operation: str
    debezium_op: str
    customer_id: Optional[str]
    before: Optional[Dict[str, Any]]
    after: Optional[Dict[str, Any]]
    changed_fields: Dict[str, Dict[str, Any]] = field(default_factory=dict)
    event_timestamp: str = ""
    source_table: str = ""
    source_metadata: Dict[str, Any] = field(default_factory=dict)
    kafka_topic: str = ""
    kafka_partition: int = 0
    kafka_offset: int = 0

    def to_dict(self) -> Dict[str, Any]:
        """Serialize the normalized event to a plain dictionary."""
        return asdict(self)


@dataclass
class ParseResult:
    """Result of parsing a raw Kafka message from Debezium."""

    event: Optional[NormalizedCDCEvent] = None
    is_tombstone: bool = False
    error: Optional[str] = None
