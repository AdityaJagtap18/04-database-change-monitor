"""Controlled PostgreSQL change generator for the CDC demonstration."""

from datetime import datetime, timezone
from pathlib import Path
import sys
import time

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from src.database import (
    delete_customer,
    insert_customer,
    update_customer_email,
    update_customer_phone,
)


def run_demo_changes(delay_seconds: float = 1.5) -> list[str]:
    """Execute a predictable sequence of INSERT, UPDATE, UPDATE, and DELETE operations."""
    suffix = datetime.now(timezone.utc).strftime("%H%M%S")
    temp_id = f"C9{suffix[-2:]}"
    logs: list[str] = []

    def _log(msg: str) -> None:
        print(msg, flush=True)
        logs.append(msg)

    _log(f"1. INSERT customer {temp_id} (Alice Vance)...")
    insert_customer(
        customer_id=temp_id,
        first_name="Alice",
        last_name="Vance",
        email=f"alice.vance.{suffix}@example.com",
        phone="+1-555-0199",
        city="Seattle",
    )
    time.sleep(delay_seconds)

    new_email = f"aarav.sharma.{suffix}@example.com"
    _log(f"2. UPDATE customer C101 email -> {new_email}...")
    update_customer_email("C101", new_email)
    time.sleep(delay_seconds)

    new_phone = f"+1-555-{suffix[-4:]}"
    _log(f"3. UPDATE customer C102 phone -> {new_phone}...")
    update_customer_phone("C102", new_phone)
    time.sleep(delay_seconds)

    _log(f"4. DELETE temporary customer {temp_id}...")
    delete_customer(temp_id)
    _log("Completed PostgreSQL change sequence.")
    return logs


if __name__ == "__main__":
    run_demo_changes()
