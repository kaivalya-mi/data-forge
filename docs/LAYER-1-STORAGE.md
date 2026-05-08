# Layer 1: Storage & Databases — Where Data Lives

> **Your mission**: Understand the three data storage systems in Data Forge, how they differ, and why you need all three.

---

## Overview: Three Storage Systems, Three Jobs

```
┌──────────────────────┬──────────────────────┬──────────────────────┐
│   PostgreSQL         │      MinIO           │     ClickHouse       │
│   (OLTP Database)    │   (Data Lake)        │   (Analytics DB)     │
├──────────────────────┼──────────────────────┼──────────────────────┤
│ Role: SOURCE         │ Role: RAW + REFINED  │ Role: FAST QUERIES   │
│ Writes: Fast, small  │ Writes: Batch, huge  │ Reads: Optimized     │
│ Reads: Random access │ Reads: Sequential    │ Reads: Aggregation   │
│ Example: Order DB    │ Example: Lake (Iceberg/Delta) │ Example: KPIs │
└──────────────────────┴──────────────────────┴──────────────────────┘
```

Think of it like a grocery store:

- **PostgreSQL** = Checkout register (OLTP) — fast, small transactions
- **MinIO** = Warehouse (Data Lake) — bulk storage, everything archived
- **ClickHouse** = Display shelf (Analytics) — pre-arranged for quick viewing

---

## Storage System 1: PostgreSQL (OLTP Source)

### What It Is

**PostgreSQL** = Traditional relational database. Optimized for **fast writes + random reads** on structured data.

### Why We Need It in Data Forge

- **Simulates production data source** — Real companies have transactional DBs (Postgres, MySQL, Oracle)
- **Source of truth for CDC** — Debezium watches Postgres changes → streams to Kafka
- **Realistic workflow** — Practice extracting data from production systems

### How Data Forge Uses It

```
┌─────────────────────┐
│  Real Business DB   │
│   (e.g., Postgres)  │
└──────────┬──────────┘
           │ (users making transactions)
           ↓
┌──────────────────────────┐
│  Data Forge PostgreSQL   │
│  (infra/postgres/)       │
│                          │
│  Schemas:                │
│  ├─ public (data gen)    │
│  ├─ cdc_user (Debezium)  │
│  └─ replication slots    │
└──────────┬───────────────┘
           │ (Debezium CDC watches this)
           ↓
        Kafka
```

### Initialization: What Happens at Startup

When postgres container starts:

```dockerfile
# infra/postgres/Dockerfile
FROM postgres:15-alpine
COPY entrypoint.sh /docker-entrypoint-initdb.d/
COPY init-databases.sh /docker-entrypoint-initdb.d/
```

Postgres runs `init-databases.sh`:

```bash
#!/bin/bash
# Create databases needed by data generator
createdb retail          # Main retail data
createdb metrics         # Metrics/reporting

# Create CDC user for Debezium
psql -c "CREATE ROLE cdc_user WITH LOGIN PASSWORD '${POSTGRES_CDC_PASSWORD}';"
psql -c "GRANT CONNECT ON DATABASE retail TO cdc_user;"
psql -c "ALTER SYSTEM SET wal_level = logical;"  # Enable WAL for CDC
```

**Result**: Postgres starts with:

- ✅ Databases ready
- ✅ CDC user created
- ✅ Replication enabled (required for Debezium)

### Schemas in Data Forge's Postgres

```
retail (database)
├─ public (schema)
│  ├─ customers        (data generated)
│  ├─ orders           (data generated)
│  ├─ inventory        (data generated)
│  ├─ payments         (data generated)
│  └─ shipments        (data generated)
│
└─ postgres_catalog (system schema)
   └─ WAL (Write-Ahead Logs — captured by Debezium)
```

Each table: `(customer_id, order_id, timestamp, status, amount, ...)`

### How to Interact

```bash
# Connect as postgres (admin)
docker compose exec postgres psql -U postgres -d retail

# Common queries
\dt                           # List tables
SELECT * FROM customers LIMIT 5;
SELECT COUNT(*) FROM orders;

# Check CDC status
SELECT * FROM pg_publication;
SELECT * FROM pg_replication_slots;

# Monitor replication lag
SELECT slot_name, restart_lsn FROM pg_replication_slots;
```

### Connection String (for other services)

```
postgresql://postgres:password@postgres:5432/retail
```

Services connect using this pattern:

- Airflow: Stores DAG metadata + execution logs
- Data Generator: Writes synthetic data
- Debezium: Watches changes
- Spark: Reads data for processing

---

## Storage System 2: MinIO (Data Lake)

### What It Is

**MinIO** = S3-compatible object storage. You're storing files (Parquet, JSON, CSV) in a lake structure.

### Why We Need It in Data Forge

- **Simulates AWS S3** — Most data lakes run on S3 (or Azure Blob, GCS)
- **Cheap bulk storage** — Petabytes of data dirt-cheap
- **Open lakehouse support** — Works with Delta Lake, Apache Iceberg
- **Data governance layer** — Organize by Bronze/Silver/Gold medallion tiers

### The Medallion Architecture (Bronze → Silver → Gold)

MinIO buckets organize data by maturity:

```
minio/
├─ bronze/             # Raw data (exactly as received)
│  ├─ kafka/
│  │  ├─ orders/2026-04-29/...parquet
│  │  ├─ inventory/2026-04-29/...parquet
│  │  └─ customers/2026-04-29/...parquet
│  └─ postgres/
│     └─ cdc/2026-04-29/...parquet
│
├─ silver/             # Cleaned, deduplicated, transformed
│  ├─ orders_deduped.parquet
│  ├─ inventory_processed.parquet
│  └─ customer_enriched.parquet
│
└─ gold/               # Business-ready, aggregate tables
   ├─ daily_revenue.parquet
   ├─ customer_360.parquet
   └─ inventory_forecast.parquet
```

**Why this structure?**

- **Bronze** = Debugging, audit trail, data quality checks
- **Silver** = Cleaned, deduplicated, merged
- **Gold** = KPIs, dashboards, business questions answered

### How Data Flows Into MinIO

```
Step 1: Data Generator writes to Postgres + publishes to Kafka
Step 2: Debezium captures Postgres changes → Kafka
Step 3: Spark reads Kafka → processes → writes to MinIO bronze
Step 4: Spark reads bronze → transforms → writes to MinIO silver
Step 5: Trino/ClickHouse query silver & gold tiers
```

### MinIO Startup: Setup & Buckets

```bash
# infra/minio/setup-minio.sh
#!/bin/bash
# Create buckets
mc mb minio/bronze
mc mb minio/silver
mc mb minio/gold

# Set versioning (keep history)
mc version enable minio/bronze
mc version enable minio/silver
```

### How to Interact

**Via MinIO Console**: http://localhost:9001

- User: `minio`
- Password: `minio123`
- Browse buckets, view files, check storage usage

**Via CLI (mc = minio-client)**:

```bash
# List buckets
docker compose exec minio mc ls minio/

# List files in bronze/
docker compose exec minio mc ls minio/bronze/ --recursive

# Upload local file
docker compose exec minio mc cp /path/local.parquet minio/bronze/

# Download file
docker compose exec minio mc cp minio/bronze/file.parquet /local/path/
```

**Via S3 SDK** (from Spark, Python, etc.):

```python
import boto3
s3 = boto3.client(
    's3',
    endpoint_url='http://minio:9000',
    aws_access_key_id='minio',
    aws_secret_access_key='minio123'
)
s3.list_objects_v2(Bucket='bronze')
```

### Connection String (S3 endpoint)

```
s3://bronze/kafka/orders/2026-04-29/
s3://silver/orders_deduped.parquet

# In Spark:
df.read.parquet("s3a://silver/orders_deduped.parquet")
```

---

## Storage System 3: ClickHouse (Analytics Database)

### What It Is

**ClickHouse** = Columnar OLAP database. Optimized for **fast aggregation queries** on huge datasets.

### Why We Need It (vs Just Querying MinIO)

Compare:

```sql
-- Query 1: MinIO (Parquet files)
SELECT order_date, SUM(amount) FROM orders_deduped.parquet
WHERE order_date >= '2026-01-01'
-- Reads: ALL parquet files (could be TB+)
-- Speed: Minutes

-- Query 2: ClickHouse (pre-aggregated, indexed)
SELECT order_date, SUM(amount) FROM orders
WHERE order_date >= '2026-01-01'
-- Reads: Only relevant blocks
-- Speed: Milliseconds
```

ClickHouse keeps frequently-queried data hot and indexed.

### How Data Gets Into ClickHouse

```
MinIO (silver tier)
    ↓ (Spark job or Airflow task)
Read parquet → Transform → Write to ClickHouse
    ↓
ClickHouse (ready for analytics)
    ↓ (Superset queries this)
Dashboards & Reports
```

### ClickHouse Schema in Data Forge

```sql
-- ClickHouse database structure
clickhouse/
├─ default.orders
│  ├─ order_id (Int64, primary key)
│  ├─ order_date (Date, partitioned)
│  ├─ customer_id (Int64)
│  ├─ amount (Float64)
│  └─ status (String)
│
├─ default.inventory
│  ├─ sku (String, primary key)
│  ├─ warehouse (String)
│  ├─ quantity (Int64)
│  └─ last_updated (DateTime)
│
└─ default.daily_revenue_mv (materialized view)
   └─ Auto-updates as orders table changes
```

### How to Interact

```bash
# Connect to ClickHouse CLI
docker compose exec clickhouse clickhouse-client

# Common queries
SHOW DATABASES;
SHOW TABLES IN default;
SELECT * FROM orders LIMIT 5;
SELECT COUNT(*) FROM orders;
SELECT order_date, SUM(amount) FROM orders GROUP BY order_date;

# Check table structure
DESCRIBE orders;

# Check storage
SELECT table, formatReadableSize(sum(bytes)) FROM system.parts
GROUP BY table;
```

**Via HTTP**:

```bash
curl "http://localhost:8123/?query=SELECT%20*%20FROM%20orders%20LIMIT%205"
```

**Via Superset UI**: http://localhost:8089

- Already connected to ClickHouse
- Build dashboards visually

### Connection String

```
clickhouse://clickhouse:9000/default
```

---

## How All Three Storage Systems Work Together

### The Data Pipeline

```
┌─────────────────────────────────────────────────────────────┐
│                    Data Generation                          │
│  (infra/data-generator/)                                   │
└────┬────────────────────────────────────────────┬──────────┘
     │                                            │
     ↓ (inserts)                                  ↓ (publishes)
┌─────────────────────┐                   ┌──────────────────┐
│    PostgreSQL       │                   │   Kafka Topics   │
│  (source OLTP)      │                   │  (event stream)  │
└────┬────────────────┘                   └────┬─────────────┘
     │ (Debezium CDC)                          │ (Spark reads)
     └───────┬─────────────────────────────────┘
             ↓
     ┌───────────────────┐
     │  MinIO Bronze     │
     │  (raw data)       │
     └────┬──────────────┘
          │ (Spark transforms)
          ↓
     ┌────────────────────┐
     │  MinIO Silver      │
     │  (clean data)      │
     └────┬───────────────┘
          │ (daily batch load)
          ↓
     ┌──────────────────────┐
     │   ClickHouse         │
     │   (query-optimized)  │
     └────┬─────────────────┘
          │ (SQL queries)
          ↓
     ┌──────────────────────┐
     │   Superset           │
     │   (dashboards)       │
     └──────────────────────┘
```

### Key Rules

1. **PostgreSQL** = Single source of truth during peak hours
2. **MinIO** = Long-term archive + processing intermediate store
3. **ClickHouse** = Denormalized, aggregated, query-optimized

Never the other way around — ClickHouse can't be your source.

---

## Redis Bonus: The Cache Layer

**Redis** = Ultra-fast in-memory key-value store. Used for:

- Airflow task state + metadata
- Session storage
- Caching frequent queries

Not a primary storage system, but speeds everything up.

```bash
# Check Redis
docker compose exec redis redis-cli

# List keys
KEYS *

# Get a value
GET airflow_task_state_xyz
```

---

## Troubleshooting Storage Issues

### PostgreSQL connection refused

```bash
docker compose logs postgres    # Check initialization
docker compose exec postgres pg_isready
```

### MinIO bucket missing

```bash
docker compose exec minio mc ls minio/  # List buckets
docker compose exec minio mc mb minio/bronze  # Create if missing
```

### ClickHouse query slow

```bash
# Check table structure and partitions
DESCRIBE orders;
SELECT table, partition, sum(bytes) FROM system.parts
GROUP BY table, partition;
```

---

## Quick Reference: What Goes Where

| Type of Data           | PostgreSQL | MinIO  | ClickHouse |
| ---------------------- | ---------- | ------ | ---------- |
| Real-time transactions | ✅ YES     | ❌ NO  | ❌ NO      |
| Historical archive     | ❌ NO      | ✅ YES | ❌ NO      |
| Fast aggregations      | ❌ NO      | ❌ NO  | ✅ YES     |
| Small frequent updates | ✅ YES     | ❌ NO  | ❌ NO      |
| Huge sequential reads  | ❌ NO      | ✅ YES | ✅ YES     |
| Real-time dashboards   | ❌ NO      | ❌ NO  | ✅ YES     |

---

## Next Steps

✅ Understand: PostgreSQL (source), MinIO (lake), ClickHouse (analytics)  
✅ Understand: Medallion architecture  
✅ Understand: Why you need all three

**When ready**, move to → **Layer 2: Streaming & Message Queues**

This is where events flow. Data moves via Kafka.
