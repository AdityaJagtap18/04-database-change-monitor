"""Standalone Kafka consumer for Debezium PostgreSQL CDC events."""

from datetime import datetime, timezone
import json
import logging
import os
from pathlib import Path
import signal
import sys
import time
from typing import Optional

from confluent_kafka import Consumer, KafkaError, KafkaException

from config.settings import settings
from src.event_parser import parse_debezium_message
from src.event_store import EventStore

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
logger = logging.getLogger("cdc_consumer")


def write_heartbeat(
    heartbeat_path: Path,
    status: str,
    events_processed: int,
    tombstones_skipped: int,
    errors_skipped: int,
) -> None:
    """Persist consumer heartbeat metadata for UI status inspection."""
    heartbeat_path.parent.mkdir(parents=True, exist_ok=True)
    payload = {
        "pid": os.getpid(),
        "status": status,
        "topic": settings.kafka_topic,
        "consumer_group": settings.kafka_consumer_group,
        "events_processed": events_processed,
        "tombstones_skipped": tombstones_skipped,
        "errors_skipped": errors_skipped,
        "updated_at": datetime.now(timezone.utc).isoformat(),
    }
    tmp_path = heartbeat_path.with_suffix(".tmp")
    tmp_path.write_text(json.dumps(payload, indent=2), encoding="utf-8")
    tmp_path.replace(heartbeat_path)


def run_consumer(max_messages: Optional[int] = None) -> None:
    """Run the Kafka CDC consumer loop until interrupted or max_messages reached."""
    running = True

    def _handle_signal(signum: int, _frame: object) -> None:
        nonlocal running
        logger.info("Received signal %s; shutting down consumer gracefully...", signum)
        running = False

    signal.signal(signal.SIGINT, _handle_signal)
    signal.signal(signal.SIGTERM, _handle_signal)

    store = EventStore(settings.event_log_path)
    consumer_conf = {
        "bootstrap.servers": settings.kafka_bootstrap_servers,
        "group.id": settings.kafka_consumer_group,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    }

    consumer = Consumer(consumer_conf)
    consumer.subscribe([settings.kafka_topic])
    logger.info(
        "Subscribed to topic '%s' on '%s' (group='%s')",
        settings.kafka_topic,
        settings.kafka_bootstrap_servers,
        settings.kafka_consumer_group,
    )

    events_processed = 0
    tombstones_skipped = 0
    errors_skipped = 0
    last_heartbeat = 0.0

    try:
        while running:
            now = time.monotonic()
            if now - last_heartbeat >= 2.0:
                write_heartbeat(
                    settings.consumer_heartbeat_path,
                    status="running",
                    events_processed=events_processed,
                    tombstones_skipped=tombstones_skipped,
                    errors_skipped=errors_skipped,
                )
                last_heartbeat = now

            msg = consumer.poll(timeout=1.0)
            if msg is None:
                continue

            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    continue
                if msg.error().code() == KafkaError.UNKNOWN_TOPIC_OR_PART:
                    logger.warning("Topic '%s' not available yet; waiting...", settings.kafka_topic)
                    time.sleep(2.0)
                    continue
                raise KafkaException(msg.error())

            result = parse_debezium_message(
                raw_value=msg.value(),
                kafka_topic=msg.topic(),
                kafka_partition=msg.partition(),
                kafka_offset=msg.offset(),
                raw_key=msg.key(),
            )

            if result.is_tombstone:
                tombstones_skipped += 1
                logger.info(
                    "Skipped tombstone message at %s[%d]@%d",
                    msg.topic(),
                    msg.partition(),
                    msg.offset(),
                )
                consumer.commit(message=msg, asynchronous=False)
                continue

            if result.error or result.event is None:
                errors_skipped += 1
                logger.warning(
                    "Skipped malformed/unsupported message at %s[%d]@%d: %s",
                    msg.topic(),
                    msg.partition(),
                    msg.offset(),
                    result.error,
                )
                consumer.commit(message=msg, asynchronous=False)
                continue

            written = store.append(result.event)
            consumer.commit(message=msg, asynchronous=False)

            if written:
                events_processed += 1
                changed = ", ".join(result.event.changed_fields.keys()) or "-"
                logger.info(
                    "Logged %s event | customer_id=%s | changed=[%s] | offset=%d",
                    result.event.operation,
                    result.event.customer_id,
                    changed,
                    result.event.kafka_offset,
                )
            else:
                logger.info(
                    "Skipped duplicate event at %s[%d]@%d",
                    result.event.kafka_topic,
                    result.event.kafka_partition,
                    result.event.kafka_offset,
                )

            if max_messages is not None and events_processed >= max_messages:
                logger.info("Reached max_messages=%d; stopping.", max_messages)
                break
    finally:
        write_heartbeat(
            settings.consumer_heartbeat_path,
            status="stopped",
            events_processed=events_processed,
            tombstones_skipped=tombstones_skipped,
            errors_skipped=errors_skipped,
        )
        consumer.close()
        logger.info("Kafka consumer closed.")


if __name__ == "__main__":
    try:
        run_consumer()
    except Exception as exc:
        logger.exception("Consumer exited with error: %s", exc)
        sys.exit(1)
