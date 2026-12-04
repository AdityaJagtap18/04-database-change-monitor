"""JSONL event log store with duplicate protection by Kafka coordinates."""

import json
from pathlib import Path
from typing import Any, Dict, List, Set, Tuple

from src.models import NormalizedCDCEvent

KafkaCoord = Tuple[str, int, int]


class EventStore:
    """Thread/process-safe JSONL store for normalized CDC events."""

    def __init__(self, log_path: Path) -> None:
        self.log_path = Path(log_path)
        self.log_path.parent.mkdir(parents=True, exist_ok=True)
        self._seen_coords: Set[KafkaCoord] = self._load_existing_coords()

    def _load_existing_coords(self) -> Set[KafkaCoord]:
        coords: Set[KafkaCoord] = set()
        if not self.log_path.exists():
            return coords
        with self.log_path.open("r", encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if not line:
                    continue
                try:
                    data = json.loads(line)
                    coord = (
                        str(data.get("kafka_topic", "")),
                        int(data.get("kafka_partition", 0)),
                        int(data.get("kafka_offset", 0)),
                    )
                    coords.add(coord)
                except (json.JSONDecodeError, TypeError, ValueError):
                    continue
        return coords

    def is_duplicate(self, event: NormalizedCDCEvent) -> bool:
        """Return True if an event with the same Kafka topic, partition, and offset was already logged."""
        coord: KafkaCoord = (event.kafka_topic, event.kafka_partition, event.kafka_offset)
        return coord in self._seen_coords

    def append(self, event: NormalizedCDCEvent) -> bool:
        """Append a normalized event to the JSONL log if not already present.

        Returns True if written, False if skipped as a duplicate.
        """
        coord: KafkaCoord = (event.kafka_topic, event.kafka_partition, event.kafka_offset)
        if coord in self._seen_coords:
            return False

        self.log_path.parent.mkdir(parents=True, exist_ok=True)
        serialized = json.dumps(event.to_dict(), ensure_ascii=False)
        with self.log_path.open("a", encoding="utf-8") as f:
            f.write(serialized + "\n")
            f.flush()

        self._seen_coords.add(coord)
        return True

    def read_all(self) -> List[Dict[str, Any]]:
        """Read all valid normalized events from the JSONL log."""
        if not self.log_path.exists():
            return []
        events: List[Dict[str, Any]] = []
        with self.log_path.open("r", encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if not line:
                    continue
                try:
                    record = json.loads(line)
                    if isinstance(record, dict):
                        events.append(record)
                except json.JSONDecodeError:
                    continue
        return events

    def clear(self) -> None:
        """Clear all events from the local JSONL log and reset deduplication state."""
        if self.log_path.exists():
            self.log_path.write_text("", encoding="utf-8")
        self._seen_coords.clear()
