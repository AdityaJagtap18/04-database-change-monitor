"""PostgreSQL connection and customer CRUD helpers for the CDC demonstration."""

from contextlib import contextmanager
from typing import Any, Dict, Iterator, Optional

import psycopg2
from psycopg2.extensions import connection as PgConnection

from config.settings import settings


@contextmanager
def get_connection() -> Iterator[PgConnection]:
    """Open a PostgreSQL connection using configured settings and close it on exit."""
    conn = psycopg2.connect(
        host=settings.postgres_host,
        port=settings.postgres_port,
        dbname=settings.postgres_db,
        user=settings.postgres_user,
        password=settings.postgres_password,
        connect_timeout=5,
    )
    try:
        yield conn
    finally:
        conn.close()


def check_postgres_health() -> Dict[str, Any]:
    """Verify PostgreSQL connectivity and logical replication settings."""
    try:
        with get_connection() as conn:
            with conn.cursor() as cur:
                cur.execute("SHOW wal_level;")
                wal_level = cur.fetchone()[0]
                cur.execute("SELECT COUNT(*) FROM public.customers;")
                customer_count = cur.fetchone()[0]
        return {
            "ok": True,
            "wal_level": wal_level,
            "customer_count": customer_count,
            "error": None,
        }
    except Exception as exc:
        return {"ok": False, "wal_level": None, "customer_count": None, "error": str(exc)}


def insert_customer(
    customer_id: str,
    first_name: str,
    last_name: str,
    email: str,
    phone: str,
    city: str,
) -> None:
    """Insert or upsert a customer record using parameterized SQL."""
    sql = """
        INSERT INTO public.customers (customer_id, first_name, last_name, email, phone, city)
        VALUES (%s, %s, %s, %s, %s, %s)
        ON CONFLICT (customer_id) DO UPDATE SET
            first_name = EXCLUDED.first_name,
            last_name  = EXCLUDED.last_name,
            email      = EXCLUDED.email,
            phone      = EXCLUDED.phone,
            city       = EXCLUDED.city,
            updated_at = NOW();
    """
    with get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(sql, (customer_id, first_name, last_name, email, phone, city))
        conn.commit()


def update_customer_email(customer_id: str, new_email: str) -> int:
    """Update a customer's email address and return affected row count."""
    sql = """
        UPDATE public.customers
        SET email = %s, updated_at = NOW()
        WHERE customer_id = %s;
    """
    with get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(sql, (new_email, customer_id))
            updated = cur.rowcount
        conn.commit()
    return updated


def update_customer_phone(customer_id: str, new_phone: str) -> int:
    """Update a customer's phone number and return affected row count."""
    sql = """
        UPDATE public.customers
        SET phone = %s, updated_at = NOW()
        WHERE customer_id = %s;
    """
    with get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(sql, (new_phone, customer_id))
            updated = cur.rowcount
        conn.commit()
    return updated


def delete_customer(customer_id: str) -> int:
    """Delete a customer by ID and return affected row count."""
    sql = "DELETE FROM public.customers WHERE customer_id = %s;"
    with get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(sql, (customer_id,))
            deleted = cur.rowcount
        conn.commit()
    return deleted


def get_customer(customer_id: str) -> Optional[Dict[str, Any]]:
    """Fetch a single customer row as a dictionary, or None if not found."""
    sql = """
        SELECT customer_id, first_name, last_name, email, phone, city, created_at, updated_at
        FROM public.customers
        WHERE customer_id = %s;
    """
    with get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(sql, (customer_id,))
            row = cur.fetchone()
            if row is None:
                return None
            columns = [desc[0] for desc in cur.description]
            return dict(zip(columns, row))
