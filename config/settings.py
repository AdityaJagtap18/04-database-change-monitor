"""Centralized configuration loaded from environment variables."""

import os
from dataclasses import dataclass
from pathlib import Path
from dotenv import load_dotenv

BASE_DIR = Path(__file__).resolve().parent.parent
load_dotenv(BASE_DIR / ".env")


@dataclass(frozen=True)
class Settings:
    """Application settings for PostgreSQL, Kafka, Debezium Connect, and local storage."""

    postgres_db: str = os.getenv("POSTGRES_DB", "cdc_demo")
    postgres_user: str = os.getenv("POSTGRES_USER", "cdc_user")
    postgres_password: str = os.getenv("POSTGRES_PASSWORD", "cdc_local_dev_password")
    postgres_host: str = os.getenv("POSTGRES_HOST", "localhost")
    postgres_port: int = int(os.getenv("POSTGRES_PORT", "5432"))

    kafka_bootstrap_servers: str = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    kafka_topic: str = os.getenv("KAFKA_TOPIC", "cdc_demo.public.customers")
    kafka_consumer_group: str = os.getenv("KAFKA_CONSUMER_GROUP", "cdc-python-consumer")

    connect_url: str = os.getenv("CONNECT_URL", "http://localhost:8083")
    connector_name: str = os.getenv("CONNECTOR_NAME", "postgres-customers-connector")

    event_log_path: Path = BASE_DIR / os.getenv("EVENT_LOG_PATH", "data/events/cdc_events.jsonl")
    consumer_heartbeat_path: Path = BASE_DIR / os.getenv(
        "CONSUMER_HEARTBEAT_PATH", "data/events/consumer_heartbeat.json"
    )
    connector_config_path: Path = BASE_DIR / "connector" / "postgres-connector.json"


settings = Settings()
