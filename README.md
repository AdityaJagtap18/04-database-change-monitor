# Database Change Monitor (CDC)

A local Change Data Capture (CDC) demonstration using **PostgreSQL**, **Debezium PostgreSQL Connector**, **Apache Kafka (KRaft mode)**, a **Python (`confluent-kafka`) consumer**, and a **Streamlit** event viewer.

## What is Change Data Capture (CDC)?

Change Data Capture (CDC) is an architectural pattern that captures row-level inserts, updates, and deletes from a database's transaction log in near real time and streams them to downstream consumers.

### Why Polling is Inefficient

Traditional polling (`SELECT * FROM customers WHERE updated_at > :last_seen`) has several drawbacks:
- Adds repeated read load to the primary database even when no rows changed.
- Misses hard `DELETE` operations unless soft-delete flags are maintained everywhere.
- Struggles to capture intermediate updates between polling intervals and introduces latency.

With log-based CDC, **Debezium** reads PostgreSQL's Write-Ahead Log (WAL) via logical replication (`pgoutput`), capturing every committed change without polling queries.

## Architecture

```
PostgreSQL (wal_level=logical, public.customers)
        |
        v  (pgoutput logical replication stream)
Debezium PostgreSQL Connector (Kafka Connect)
        |
        v  (JSON envelopes)
Apache Kafka (KRaft mode, topic: cdc_demo.public.customers)
        |
        v  (confluent-kafka, manual offset commits)
Python Kafka Consumer (src/consumer.py)
        |
        v  (normalized events, deduplicated)
JSONL Event Log (data/events/cdc_events.jsonl)
        |
        v
Streamlit Event Viewer (app.py)
```

## Key Technical Details

### PostgreSQL Logical Replication

`docker-compose.yml` starts `postgres:16.4-alpine` with:
- `wal_level=logical`
- `max_wal_senders=4`
- `max_replication_slots=4`

`sql/init.sql` creates `public.customers` with `REPLICA IDENTITY FULL` (so `before` values are populated for all columns on `UPDATE` and `DELETE`) and creates the `cdc_demo_pub` publication. `sql/sample_data.sql` seeds 20 idempotent customer records (`C101`–`C120`).

### Debezium Connector Configuration

Configured in [`connector/postgres-connector.json`](connector/postgres-connector.json):
- Connector class: `io.debezium.connector.postgresql.PostgresConnector`
- Plugin: `pgoutput`
- Publication: `cdc_demo_pub`
- Replication slot: `cdc_demo_slot` (`slot.drop.on.stop=false`)
- Topic prefix: `cdc_demo` -> topic `cdc_demo.public.customers`
- JSON converters with schemas disabled (`schemas.enable=false`)

### Debezium Event Envelope & Operations

Each message contains `before`, `after`, `source`, `op`, and `ts_ms`:

| `op` | Meaning | Normalized Operation |
|---|---|---|
| `c` | Create / insert | `INSERT` |
| `u` | Update | `UPDATE` |
| `d` | Delete | `DELETE` |
| `r` | Initial snapshot read | `SNAPSHOT` |

- **Updates**: `src/event_parser.py` compares `before` and `after` to compute `changed_fields`.
- **Deletes & Tombstones**: After a `d` event, Debezium emits a Kafka tombstone (`null` value) for log compaction. The consumer skips tombstones so they are not logged as duplicate deletes.
- **Snapshots**: `r` events are labeled `SNAPSHOT` rather than `INSERT`.

## Setup & Exact Linux Commands

### 1. Create and activate the virtual environment

```bash
cd ~/Desktop/04-database-change-monitor
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

### 2. Configure environment variables

```bash
cp .env.example .env
# Edit .env if ports 5432 or 8501 are already occupied on your host
```

### 3. Start Docker infrastructure

```bash
docker compose up -d
```

Verify containers and health:

```bash
docker compose ps
```

### 4. Register the Debezium connector

```bash
python scripts/setup_connector.py
```

Inspect connector configuration and status via the Kafka Connect REST API:

```bash
curl -s http://localhost:8083/connectors | jq .
curl -s http://localhost:8083/connectors/postgres-customers-connector | jq .
curl -s http://localhost:8083/connectors/postgres-customers-connector/status | jq .
```

### 5. Start the standalone Python Kafka consumer

```bash
python -m src.consumer
```

### 6. Generate controlled database changes

In a second terminal (with `.venv` activated):

```bash
python generate_changes.py
```

### 7. Open the Streamlit UI

In a third terminal (with `.venv` activated):

```bash
streamlit run app.py --server.port 8502
```

### 8. Check infrastructure status

```bash
python scripts/check_status.py
```

### 9. Run unit tests

```bash
pytest -v
```

### 10. Stop the infrastructure

```bash
docker compose down
# To also remove persisted volumes:
docker compose down -v
```

## Known Limitations

- Single-node Kafka KRaft and single-task Debezium Connect setup intended strictly for local demonstration.
- Events are persisted to a local JSONL file (`data/events/cdc_events.jsonl`), which is not designed for high-volume production retention.
- No Schema Registry, TLS, or SASL authentication is configured.
