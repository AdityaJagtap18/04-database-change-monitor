"""Streamlit UI for the PostgreSQL + Debezium + Kafka CDC Demonstration."""

from datetime import datetime
import pandas as pd
import streamlit as st

from config.settings import settings
from scripts.check_status import (
    check_connect_health,
    check_consumer_health,
    check_kafka_health,
)
from scripts.generate_changes import run_demo_changes
from src.database import check_postgres_health
from src.event_store import EventStore

st.set_page_config(
    page_title="Database Change Monitor (CDC)",
    page_icon="🔄",
    layout="wide",
)

st.title("Database Change Monitor (CDC)")
st.caption(
    "Real-time Change Data Capture pipeline: PostgreSQL WAL → Debezium → Kafka (KRaft) → Python Consumer → JSONL Log"
)

store = EventStore(settings.event_log_path)


# --- Section A: Infrastructure Status ---
st.header("A. Infrastructure Status")

pg_status = check_postgres_health()
kafka_status = check_kafka_health()
connect_status = check_connect_health()
consumer_status = check_consumer_health()

cols = st.columns(5)

with cols[0]:
    if pg_status["ok"]:
        st.success(f"PostgreSQL: Connected\n\n`wal_level={pg_status['wal_level']}` | Rows: {pg_status['customer_count']}")
    else:
        st.error(f"PostgreSQL: Disconnected\n\n{pg_status['error']}")

with cols[1]:
    if kafka_status["ok"]:
        topic_msg = "Topic ready" if kafka_status["topic_exists"] else "Topic not created yet"
        st.success(f"Kafka (KRaft): Connected\n\nBrokers: {kafka_status['broker_count']} | {topic_msg}")
    else:
        st.error(f"Kafka (KRaft): Disconnected\n\n{kafka_status['error']}")

with cols[2]:
    if connect_status["ok"]:
        st.success("Debezium Connect: Reachable\n\nREST API responding")
    else:
        st.error(f"Debezium Connect: Unreachable\n\n{connect_status['error']}")

with cols[3]:
    conn_state = connect_status.get("connector_state", "UNKNOWN")
    if connect_status.get("connector_registered") and conn_state == "RUNNING":
        tasks = ", ".join(connect_status.get("task_states", [])) or "none"
        st.success(f"Connector: {conn_state}\n\nTasks: {tasks}")
    elif connect_status.get("connector_registered"):
        st.warning(f"Connector: {conn_state}\n\n{connect_status.get('error') or 'Check connector status'}")
    else:
        st.error(f"Connector: {conn_state}\n\n{connect_status.get('error') or 'Not registered'}")

with cols[4]:
    if consumer_status["ok"]:
        st.success(
            f"Python Consumer: Running\n\nProcessed: {consumer_status.get('events_processed', 0)} "
            f"({consumer_status.get('age_seconds', 0)}s ago)"
        )
    else:
        st.warning(f"Python Consumer: {consumer_status['status']}\n\n{consumer_status['error']}")


# --- Section E: Demonstration Controls (placed near top for easy workflow) ---
st.header("E. Demonstration Controls")
st.info(
    "Database operations below execute real SQL queries against PostgreSQL. "
    "Events only appear in the viewer after Debezium captures the WAL change, publishes to Kafka, "
    "and the standalone Python consumer writes to the JSONL log."
)

ctrl_col1, ctrl_col2, ctrl_col3 = st.columns([2, 1, 2])

with ctrl_col1:
    if st.button("Run Sample Change Generator", type="primary", use_container_width=True):
        if not pg_status["ok"]:
            st.error(f"Cannot run change generator: PostgreSQL is unavailable ({pg_status['error']})")
        else:
            with st.spinner("Executing INSERT, UPDATE (email), UPDATE (phone), and DELETE in PostgreSQL..."):
                try:
                    logs = run_demo_changes(delay_seconds=1.0)
                    st.success("Database operations executed. Click 'Refresh Events' if the consumer is still catching up.")
                    st.code("\n".join(logs), language="text")
                except Exception as exc:
                    st.error(f"Database operation failed: {exc}")

with ctrl_col2:
    if st.button("Refresh Events", use_container_width=True):
        st.rerun()

with ctrl_col3:
    confirm_clear = st.checkbox("Confirm clear local event log", key="confirm_clear_log")
    if st.button("Clear Local Event Log", disabled=not confirm_clear, use_container_width=True):
        store.clear()
        st.success("Cleared local JSONL event log.")
        st.rerun()


# --- Load actual received events ---
events = store.read_all()

# --- Section B: Event Overview ---
st.header("B. Event Overview")

total_events = len(events)
insert_count = sum(1 for e in events if e.get("operation") == "INSERT")
update_count = sum(1 for e in events if e.get("operation") == "UPDATE")
delete_count = sum(1 for e in events if e.get("operation") == "DELETE")
snapshot_count = sum(1 for e in events if e.get("operation") == "SNAPSHOT")

m1, m2, m3, m4, m5 = st.columns(5)
m1.metric("Total Events", total_events)
m2.metric("Inserts (c)", insert_count)
m3.metric("Updates (u)", update_count)
m4.metric("Deletes (d)", delete_count)
m5.metric("Snapshots (r)", snapshot_count)


# --- Section C: Change Event Viewer ---
st.header("C. Change Event Viewer")

if not events:
    st.info("No CDC events logged yet. Start the infrastructure, register the connector, and run the Python consumer.")
else:
    df = pd.DataFrame(events)
    df["changed_fields_str"] = df["changed_fields"].apply(
        lambda cf: ", ".join(cf.keys()) if isinstance(cf, dict) and cf else "-"
    )
    df["parsed_dt"] = pd.to_datetime(df["event_timestamp"], errors="coerce", utc=True)

    f_col1, f_col2, f_col3 = st.columns(3)
    with f_col1:
        op_options = sorted(df["operation"].dropna().unique().tolist())
        selected_ops = st.multiselect("Filter by Operation", options=op_options, default=op_options)
    with f_col2:
        customer_filter = st.text_input("Filter by Customer ID (exact or substring)").strip()
    with f_col3:
        min_dt = df["parsed_dt"].min()
        max_dt = df["parsed_dt"].max()
        date_range = None
        if pd.notna(min_dt) and pd.notna(max_dt):
            date_range = st.date_input(
                "Filter by Date (UTC)",
                value=(min_dt.date(), max_dt.date()),
            )

    filtered = df[df["operation"].isin(selected_ops)].copy()
    if customer_filter:
        filtered = filtered[
            filtered["customer_id"].fillna("").astype(str).str.contains(customer_filter, case=False, na=False)
        ]
    if date_range and isinstance(date_range, tuple) and len(date_range) == 2:
        start_d, end_d = date_range
        filtered = filtered[
            (filtered["parsed_dt"].dt.date >= start_d) & (filtered["parsed_dt"].dt.date <= end_d)
        ]

    # Show newest events first
    filtered = filtered.sort_values(by=["kafka_offset"], ascending=False)

    display_df = filtered[
        ["event_timestamp", "operation", "customer_id", "changed_fields_str", "kafka_topic", "kafka_offset"]
    ].rename(
        columns={
            "event_timestamp": "Timestamp",
            "operation": "Operation",
            "customer_id": "Customer ID",
            "changed_fields_str": "Changed Fields",
            "kafka_topic": "Kafka Topic",
            "kafka_offset": "Offset",
        }
    )

    st.dataframe(display_df, use_container_width=True, hide_index=True)

    # --- Section D: Event Details ---
    st.header("D. Event Details")
    if filtered.empty:
        st.info("No events match the current filters.")
    else:
        event_options = filtered["event_id"].tolist()
        selected_event_id = st.selectbox(
            "Select an event to inspect",
            options=event_options,
            format_func=lambda eid: (
                f"{eid} | "
                f"{filtered.loc[filtered['event_id'] == eid, 'operation'].values[0]} | "
                f"Customer {filtered.loc[filtered['event_id'] == eid, 'customer_id'].values[0]}"
            ),
        )

        selected_event = next((e for e in events if e.get("event_id") == selected_event_id), None)
        if selected_event:
            d1, d2 = st.columns(2)
            with d1:
                st.subheader("Before Values")
                st.json(selected_event.get("before"))
            with d2:
                st.subheader("After Values")
                st.json(selected_event.get("after"))

            d3, d4 = st.columns(2)
            with d3:
                st.subheader("Changed Fields")
                st.json(selected_event.get("changed_fields"))
                st.subheader("Debezium & Kafka Metadata")
                st.json(
                    {
                        "event_id": selected_event.get("event_id"),
                        "operation": selected_event.get("operation"),
                        "debezium_op": selected_event.get("debezium_op"),
                        "source_table": selected_event.get("source_table"),
                        "kafka_topic": selected_event.get("kafka_topic"),
                        "kafka_partition": selected_event.get("kafka_partition"),
                        "kafka_offset": selected_event.get("kafka_offset"),
                        "event_timestamp": selected_event.get("event_timestamp"),
                    }
                )
            with d4:
                st.subheader("Source Metadata")
                st.json(selected_event.get("source_metadata"))
