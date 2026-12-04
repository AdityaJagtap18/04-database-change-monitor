"""Register and verify the Debezium PostgreSQL connector via Kafka Connect REST API."""

import json
from pathlib import Path
import sys
import time
from typing import Any, Dict

import requests

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from config.settings import settings


def wait_for_connect(connect_url: str, timeout_seconds: int = 90) -> None:
    """Poll Kafka Connect REST API until it responds with HTTP 200."""
    deadline = time.monotonic() + timeout_seconds
    url = f"{connect_url.rstrip('/')}/connectors"
    while time.monotonic() < deadline:
        try:
            resp = requests.get(url, timeout=3)
            if resp.status_code == 200:
                print(f"Kafka Connect is ready at {connect_url}")
                return
        except requests.RequestException:
            pass
        time.sleep(2)
    raise TimeoutError(f"Kafka Connect at {connect_url} did not become ready within {timeout_seconds}s")


def load_connector_payload() -> Dict[str, Any]:
    """Load connector JSON configuration and apply environment overrides."""
    payload = json.loads(settings.connector_config_path.read_text(encoding="utf-8"))
    payload["name"] = settings.connector_name
    cfg = payload.setdefault("config", {})
    cfg["database.dbname"] = settings.postgres_db
    cfg["database.user"] = settings.postgres_user
    cfg["database.password"] = settings.postgres_password
    return payload


def register_if_missing(connect_url: str, payload: Dict[str, Any]) -> None:
    """Check if connector exists; register it only if missing."""
    base = connect_url.rstrip("/")
    name = payload["name"]
    resp = requests.get(f"{base}/connectors/{name}", timeout=5)
    if resp.status_code == 200:
        print(f"Connector '{name}' already exists; skipping creation.")
        return
    if resp.status_code != 404:
        raise RuntimeError(f"Unexpected response checking connector '{name}': {resp.status_code} {resp.text}")

    create_resp = requests.post(
        f"{base}/connectors",
        headers={"Content-Type": "application/json"},
        json=payload,
        timeout=10,
    )
    if create_resp.status_code not in (200, 201):
        raise RuntimeError(
            f"Failed to register connector '{name}': {create_resp.status_code} {create_resp.text}"
        )
    print(f"Registered connector '{name}' successfully.")


def verify_connector_status(connect_url: str, name: str, timeout_seconds: int = 30) -> Dict[str, Any]:
    """Wait for connector and task state to become RUNNING, or raise on failure."""
    base = connect_url.rstrip("/")
    deadline = time.monotonic() + timeout_seconds
    last_status: Dict[str, Any] = {}

    while time.monotonic() < deadline:
        resp = requests.get(f"{base}/connectors/{name}/status", timeout=5)
        if resp.status_code == 200:
            last_status = resp.json()
            connector_state = last_status.get("connector", {}).get("state")
            tasks = last_status.get("tasks", [])
            task_states = [t.get("state") for t in tasks]

            if connector_state == "FAILED":
                trace = last_status.get("connector", {}).get("trace", "")
                raise RuntimeError(f"Connector '{name}' FAILED:\n{trace}")
            for task in tasks:
                if task.get("state") == "FAILED":
                    raise RuntimeError(
                        f"Connector '{name}' task {task.get('id')} FAILED:\n{task.get('trace', '')}"
                    )

            if connector_state == "RUNNING" and tasks and all(s == "RUNNING" for s in task_states):
                return last_status
        time.sleep(2)

    raise TimeoutError(
        f"Connector '{name}' did not reach RUNNING state within {timeout_seconds}s. Last status: {last_status}"
    )


def main() -> int:
    try:
        wait_for_connect(settings.connect_url)
        payload = load_connector_payload()
        register_if_missing(settings.connect_url, payload)
        status = verify_connector_status(settings.connect_url, settings.connector_name)
        print(json.dumps(status, indent=2))
        return 0
    except Exception as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
