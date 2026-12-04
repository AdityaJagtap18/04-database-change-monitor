"""Check connectivity and health of PostgreSQL, Kafka, Debezium Connect, and the consumer."""

from datetime import datetime, timezone
import json
from pathlib import Path
import sys
from typing import Any, Dict

from confluent_kafka.admin import AdminClient
import requests

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from config.settings import settings
from src.database import check_postgres_health


def check_kafka_health() -> Dict[str, Any]:
    """Check Kafka broker connectivity and whether the CDC topic exists."""
    try:
        admin = AdminClient({"bootstrap.servers": settings.kafka_bootstrap_servers})
        md = admin.list_topics(timeout=5)
        topics = sorted(md.topics.keys())
        return {
            "ok": True,
            "broker_count": len(md.brokers),
            "topic_exists": settings.kafka_topic in topics,
            "error": None,
        }
    except Exception as exc:
        return {"ok": False, "broker_count": 0, "topic_exists": False, "error": str(exc)}


def check_connect_health() -> Dict[str, Any]:
    """Check Debezium Kafka Connect REST API and connector/task states."""
    base = settings.connect_url.rstrip("/")
    try:
        resp = requests.get(f"{base}/connectors", timeout=5)
        if resp.status_code != 200:
            return {"ok": False, "connector_state": "UNKNOWN", "error": f"HTTP {resp.status_code}"}

        connectors = resp.json()
        if settings.connector_name not in connectors:
            return {
                "ok": True,
                "connector_registered": False,
                "connector_state": "NOT_REGISTERED",
                "task_states": [],
                "error": f"Connector '{settings.connector_name}' is not registered",
            }

        status_resp = requests.get(f"{base}/connectors/{settings.connector_name}/status", timeout=5)
        status_data = status_resp.json()
        conn_state = status_data.get("connector", {}).get("state", "UNKNOWN")
        task_states = [t.get("state", "UNKNOWN") for t in status_data.get("tasks", [])]
        return {
            "ok": True,
            "connector_registered": True,
            "connector_state": conn_state,
            "task_states": task_states,
            "error": None,
        }
    except Exception as exc:
        return {
            "ok": False,
            "connector_registered": False,
            "connector_state": "UNREACHABLE",
            "task_states": [],
            "error": str(exc),
        }


def check_consumer_health(stale_after_seconds: int = 10) -> Dict[str, Any]:
    """Inspect consumer heartbeat file to determine whether the consumer is active."""
    hb_path = settings.consumer_heartbeat_path
    if not hb_path.exists():
        return {"ok": False, "status": "not_started", "error": "No consumer heartbeat file found"}
    try:
        data = json.loads(hb_path.read_text(encoding="utf-8"))
        updated_at = datetime.fromisoformat(data["updated_at"])
        age = (datetime.now(timezone.utc) - updated_at).total_seconds()
        is_running = data.get("status") == "running" and age <= stale_after_seconds
        return {
            "ok": is_running,
            "status": "running" if is_running else data.get("status", "stale"),
            "age_seconds": round(age, 1),
            "events_processed": data.get("events_processed", 0),
            "error": None if is_running else f"Heartbeat stale ({round(age, 1)}s ago) or stopped",
        }
    except Exception as exc:
        return {"ok": False, "status": "error", "error": str(exc)}


def main() -> int:
    report = {
        "postgres": check_postgres_health(),
        "kafka": check_kafka_health(),
        "debezium_connect": check_connect_health(),
        "consumer": check_consumer_health(),
    }
    print(json.dumps(report, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
