# Layer 3: Data Capture — Change Data Capture (CDC) with Debezium

> **Your mission**: Understand how Debezium captures database changes and streams them to Kafka in real-time.

---

## The Core Problem CDC Solves

### Without CDC (Batch Extract)

```
Every 6 hours:
1. Query: SELECT * FROM orders WHERE updated_at > last_run_time
2. Extract millions of rows
3. Send to data lake
4. Wait 6 hours for next batch

LATENCY: 3 hours average delay
DATA FRESHNESS: By the time it arrives, it's old news
```

### With CDC (Streaming Changes)

```
Every millisecond:
1. Postgres writes to table
2. Debezium captures change immediately
3. Publishes to Kafka
4. Spark ingests within seconds
5. Data lake has fresh data

LATENCY: <1 second
DATA FRESHNESS: Real-time
```

---

## What is Change Data Capture (CDC)?

### Conceptually

**CDC** = Real-time capture of every change (INSERT, UPDATE, DELETE) to your database.

Instead of asking "What changed since yesterday?", CDC automatically streams:

- **Inserts**: New rows
- **Updates**: Changed rows + old vs new values
- **Deletes**: Deleted rows

### Why It Matters for Data Engineering

Traditional ETL:

```
Extract (bulk query) → Transform → Load
          ↑
      Heavy DB load, slow, outdated
```

Modern ELT with CDC:

```
Capture (streaming) → Load (real-time) → Transform
          ↑
      Real-time, minimal DB impact, fresh data
```

---

## How Debezium Works

### The Architecture

```
┌─────────────────────────────────────────────────────┐
│              PostgreSQL Instance                    │
│  ┌───────────────────────────────────────────────┐  │
│  │ WAL (Write-Ahead Log)                         │  │
│  │ Offset: 0/123ABC: INSERT INTO orders...       │  │
│  │ Offset: 0/123ABD: UPDATE orders SET ...       │  │
│  │ Offset: 0/123ABE: DELETE FROM orders...       │  │
│  └─────────────────────┬─────────────────────────┘  │
│                        │ (Postgres replication slot)│
└────────────────────────┼──────────────────────────┘
                         │
                         │ Logical Replication
                         ↓
        ┌────────────────────────────────────┐
        │   Debezium Postgres Connector      │
        │   (runs in Kafka Connect cluster)  │
        │   - Reads WAL                      │
        │   - Parses changes                 │
        │   - Serializes to Avro            │
        └────────────┬─────────────────────┘
                     ↓
        ┌────────────────────────────────┐
        │   Kafka Topics                 │
        │ - db.public.orders.changelog   │
        │ - db.public.inventory.changelog│
        │ - db.public.payments.changelog │
        └────────────────────────────────┘
```

### Key Concepts

**WAL (Write-Ahead Log)** = Postgres's transaction log

- Every SQL statement is written here BEFORE changing tables
- Debezium reads this log
- Can replay to recover from failures

**Replication Slot** = Bookmark that says "Debezium has read up to here"

- Postgres keeps logs from slot onward
- If Debezium crashes, it resumes from slot position
- Prevents data loss

**Logical Replication** = Postgres sends logical changes (INSERT/UPDATE/DELETE) instead of raw block changes

- wal_level = logical (required)
- Enables plugins like Debezium to stream changes

**Change Event** = What Debezium sends to Kafka

```json
{
  "before": null, // Previous row values (null for INSERT)
  "after": {
    // New row values
    "order_id": 12345,
    "customer_id": 567,
    "amount": 99.99,
    "status": "PENDING"
  },
  "source": {
    "lsn": 23123456,
    "txId": 789
  },
  "op": "c" // Operation: c=CREATE, u=UPDATE, d=DELETE, t=TRUNCATE
}
```

---

## Debezium in Data Forge

### Startup: Registering the Connector

When Debezium starts:

```bash
# infra/debezium/start-with-connectors.sh
#!/bin/bash

# Wait for Kafka to be ready
sleep 15

# Register Postgres connector
curl -X POST http://localhost:8083/connectors \
  -H "Content-Type: application/json" \
  -d @config/demo-postgres.json
```

### Connector Configuration

```json
// infra/debezium/config/demo-postgres.json
{
  "name": "postgres-connector",
  "config": {
    "connector.class": "io.debezium.connector.postgresql.PostgresConnector",
    "database.hostname": "postgres",
    "database.port": "5432",
    "database.user": "cdc_user",
    "database.password": "cdc_password",
    "database.dbname": "retail",
    "database.server.name": "db",
    "plugin.name": "pgoutput",
    "table.include.list": "public.orders,public.inventory,public.customers,public.payments,public.shipments",
    "publication.name": "dbz_publication",
    "snapshot.mode": "initial",
    "publication.autocreate.mode": "all_tables",
    "transforms": "route",
    "transforms.route.type": "org.apache.kafka.connect.transforms.RegexRouter",
    "transforms.route.regex": "([^.]+)\\.([^.]+)\\.([^.]+)",
    "transforms.route.replacement": "$1_$3_changelog"
  }
}
```

**Key settings**:

- `database.hostname: postgres` → Connect to postgres service
- `database.user: cdc_user` → User with replication permissions
- `table.include.list` → Only capture changes to these tables
- `snapshot.mode: initial` → First, snapshot all existing data
- `plugin.name: pgoutput` → Use modern Postgres logical replication plugin
- `publication.autocreate.mode: all_tables` → Auto-create replication publication

### Topics Created

After registration, Debezium creates Kafka topics:

```
db.public.orders.changelog
db.public.inventory.changelog
db.public.customers.changelog
db.public.payments.changelog
db.public.shipments.changelog
```

Plus a system topic:

```
db.public.orders.__schema_changes
```

### The Change Flow

```
Step 1: Data Generator inserts order into Postgres
INSERT INTO orders (customer_id, amount, status)
VALUES (123, 99.99, 'PENDING');

Step 2: Postgres writes to WAL
WAL: [INSERT stmt]

Step 3: Debezium reads WAL
Sees: INSERT INTO orders

Step 4: Debezium publishes to Kafka
{
  "before": null,
  "after": {"order_id": 10001, "customer_id": 123, "amount": 99.99, "status": "PENDING"},
  "op": "c",  // CREATE
  "source": {"lsn": 23098432, "txId": 567}
}

Step 5: Spark reads from Kafka topic db.public.orders.changelog
Processes the change event
Writes to MinIO bronze/cdc/

Step 6: Data lake has the change (lag: <1 second)
```

---

## How to Monitor Debezium

### Check Connector Status

```bash
# List registered connectors
curl http://localhost:8083/connectors

# Get connector status
curl http://localhost:8083/connectors/postgres-connector/status

# Output:
{
  "name": "postgres-connector",
  "connector": {
    "state": "RUNNING",  // or FAILED
    "worker_id": "kafka-connect:8083"
  },
  "tasks": [
    {
      "id": 0,
      "state": "RUNNING",
      "worker_id": "kafka-connect:8083"
    }
  ]
}
```

### Check Replication Slot

```bash
# From within postgres container
docker compose exec postgres psql -U postgres -d retail -c "
  SELECT * FROM pg_replication_slots;
"

# Output:
#   slot_name    | plugin  | slot_type | datoid | database | ...
# ───────────────┼─────────┼───────────┼────────┼──────────┼─────
#  dbz_slot      | pgoutput| logical   | 16386  | retail   | ...
```

### Check Kafka Topics

```bash
# List topics (should see changelog topics)
docker compose exec kafka kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --list | grep changelog

# View messages from changelog topic
docker compose exec kafka kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic db.public.orders.changelog \
  --from-beginning \
  --max-messages 5
```

### Via Kafka UI

```
http://localhost:8082
Topics → db.public.orders.changelog → Messages
(Shows latest changes in human-readable format if not Avro-encoded)
```

---

## Snapshot vs Incremental

### Phase 1: Snapshot (Initial Load)

On first startup, Debezium snapshots all existing data:

```
SELECT * FROM orders;        -- Read all 1M rows
Send to Kafka as CREATE events
Topic: db.public.orders.changelog (1M messages)

BENEFIT: New consumers get full history
```

Configuration:

```json
"snapshot.mode": "initial"  // Options: initial, never, always, exported
```

### Phase 2: Incremental (Streaming)

After snapshot, only captures new changes:

```
Every time:
- INSERT → sent to Kafka
- UPDATE → sent to Kafka with before/after
- DELETE → sent to Kafka

LATENCY: <100ms typical
```

---

## Debezium's Change Event Anatomy

### Example: UPDATE

```json
{
  "schema": {
    "type": "struct",
    "fields": [
      {"name": "before", "type": "struct", ...},
      {"name": "after", "type": "struct", ...},
      {"name": "source", "type": "struct", ...},
      {"name": "op", "type": "string"},
      {"name": "ts_ms", "type": "int64"},
      {"name": "transaction", "type": "struct", ...}
    ]
  },
  "payload": {
    "before": {
      "order_id": 10001,
      "amount": 99.99,
      "status": "PENDING"
    },
    "after": {
      "order_id": 10001,
      "amount": 99.99,
      "status": "CONFIRMED"  ← Changed
    },
    "source": {
      "version": "2.1.0",
      "name": "db",
      "db": "retail",
      "schema": "public",
      "table": "orders",
      "txId": 890,
      "lsn": 23098567
    },
    "op": "u",  // UPDATE
    "ts_ms": 1704067200000
  }
}
```

**Fields**:

- `before` → Row state before change (null for INSERT)
- `after` → Row state after change
- `op` → Operation type (c=CREATE, u=UPDATE, d=DELETE)
- `source` → Metadata about where change came from
- `ts_ms` → Timestamp in milliseconds

### Spark Uses This

```python
# Spark reads Debezium change event
df = spark.read.format("kafka") \
    .option("kafka.bootstrap.servers", "kafka:9092") \
    .option("subscribe", "db.public.orders.changelog") \
    .load()

# Explode nested structure
from pyspark.sql.functions import col, from_json

schema = "... (matches Debezium schema)"
parsed_df = df.select(
    from_json(col("value"), schema).alias("change")
)

# Extract fields
change_df = parsed_df.select(
    col("change.op").alias("operation"),
    col("change.before").alias("old_values"),
    col("change.after").alias("new_values"),
    col("change.source.table").alias("source_table"),
    col("change.source.ts_ms").alias("capture_time")
)

# Now can apply CDC logic:
# - INSERT: append new_values to lake
# - UPDATE: upsert by key
# - DELETE: mark as deleted (soft delete) or remove
```

---

## CDC Patterns in Data Lake

### Pattern 1: Append-Only

Every change creates new record:

```
MinIO/bronze/cdc/orders/
├─ 2026-04-29T10:00:00.parquet
│  └─ {"op": "c", "order_id": 1, "amount": 50}
├─ 2026-04-29T10:00:05.parquet
│  └─ {"op": "u", "order_id": 1, "amount": 55, "before_amount": 50}
└─ 2026-04-29T10:00:10.parquet
   └─ {"op": "d", "order_id": 1}
```

**Pro**: Complete audit trail  
**Con**: Duplicate data, need deduplication logic

### Pattern 2: Upsert (Recommended)

Update if exists, insert if not:

```
Spark reads all changes
Groups by primary key (order_id)
Keeps LATEST change
Writes to MinIO/silver/orders_deduped/

MinIO/silver/orders_deduped/ (v2026-04-29):
├─ order_id=1 → {"amount": 55, "status": "CONFIRMED"}
├─ order_id=2 → {"amount": 100, "status": "PENDING"}
```

**Pro**: Clean, deduplicated data  
**Con**: Lose some history (but can keep in bronze)

### Pattern 3: Versioned

Keep all versions + effective dates:

```
MinIO/silver/orders_versioned/:
├─ order_id=1, version=1 (2026-04-29T10:00:00Z)
│  └─ {"amount": 50, "status": "PENDING", "effective_from": "2026-04-29T10:00:00Z", "effective_to": "2026-04-29T10:00:05Z"}
├─ order_id=1, version=2 (2026-04-29T10:00:05Z)
│  └─ {"amount": 55, "status": "PENDING", "effective_from": "2026-04-29T10:00:05Z", "effective_to": null}
```

**Pro**: Full history + ability to query "as of" any time  
**Con**: More complex logic

---

## Prerequisites: Setting Up Postgres for CDC

**Data Forge sets this up automatically**, but here's what happens behind the scenes:

### 1. Enable Logical Replication

```bash
# infra/postgres/entrypoint.sh
psql -c "ALTER SYSTEM SET wal_level = logical;"
psql -c "ALTER SYSTEM SET max_wal_senders = 10;"
psql -c "ALTER SYSTEM SET max_replication_slots = 10;"
```

### 2. Create CDC User

```sql
-- infra/postgres/init-databases.sh
CREATE ROLE cdc_user WITH LOGIN PASSWORD 'password';
GRANT CONNECT ON DATABASE retail TO cdc_user;
GRANT USAGE ON SCHEMA public TO cdc_user;
GRANT SELECT ON ALL TABLES IN SCHEMA public TO cdc_user;
GRANT REPLICATION TO cdc_user;
```

### 3. Create Publication

```sql
-- On first Debezium startup, auto-created by connector
-- But can also be manual:
CREATE PUBLICATION dbz_publication FOR TABLE orders, inventory, customers;
```

---

## Troubleshooting Debezium

### Connector won't start

```bash
# Check Kafka Connect logs
docker compose logs debezium

# Check if connector failed
curl http://localhost:8083/connectors/postgres-connector/status | jq '.connector.state'

# Common error: Connection refused
# → Postgres not ready, wait for health check

# Common error: replication slot already exists
# → Manual intervention:
docker compose exec postgres psql -U postgres -d retail -c "
  SELECT pg_drop_replication_slot('dbz_slot');
"

# Re-register connector
curl -X DELETE http://localhost:8083/connectors/postgres-connector
# Wait, then re-register
```

### Topics not appearing

```bash
# Topics are created after first INSERT into watched tables
# So if Debezium is running but no topics:
1. Insert data into postgres:
   docker compose exec postgres psql -U postgres -d retail -c \
   "INSERT INTO orders (customer_id, amount) VALUES (1, 50);"

2. Check topics again
   docker compose exec kafka kafka-topics.sh \
   --bootstrap-server localhost:9092 --list | grep changelog
```

### Replication slot keeps growing

```bash
# Indicates Debezium is not consuming
# Check connector status
curl http://localhost:8083/connectors/postgres-connector/status

# Check Kafka connectivity from Debezium container
docker compose logs debezium | grep -i "kafka\|connection"
```

---

## Quick Reference

| Concept                 | Role                                          |
| ----------------------- | --------------------------------------------- |
| **WAL**                 | Postgres's write log, captured by Debezium    |
| **Replication Slot**    | Bookmark for Debezium's position              |
| **Logical Replication** | Postgres feature that sends logical changes   |
| **Change Event**        | JSON/Avro message with before/after/op        |
| **Snapshot**            | Initial full table read                       |
| **Incremental**         | Subsequent real-time changes                  |
| **Upsert**              | Update if exists, else insert (deduplication) |

---

## Next Steps

✅ Understand: Postgres WAL, replication slots  
✅ Understand: Debezium captures and streams changes  
✅ Understand: Change events contain before/after/operation  
✅ Understand: CDC patterns (append, upsert, versioned)

**When ready**, move to → **Layer 4: Processing (Spark & Hive Metastore)**

This is where data transforms and tables get registered.
