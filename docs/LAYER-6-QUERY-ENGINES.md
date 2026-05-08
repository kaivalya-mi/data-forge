# Layer 6: Query Engines — Trino & ClickHouse for Fast Analytics

> **Your mission**: Understand distributed SQL querying and columnar analytics, and how they serve different use cases.

---

## Query Engine Landscape

### Problem: Too Many Data Sources

```
Analyst wants to query:
- Some data in S3 (via Spark)
- Some data in Postgres
- Some data in ClickHouse
- Joined together

Traditional approach:
"Download from each, join in my laptop" → Crashes

Modern approach:
"One SQL query across all sources"
```

### Solution: Federated Query Engines

```
┌──────────────────┐
│   Analyst's SQL  │
│  SELECT * FROM   │
│  orders JOIN ... │
└────────┬─────────┘
         │
    ┌────▼─────────────────────────┐
    │  Query Engine (Trino)         │
    │  - Parses SQL                 │
    │  - Plans query                │
    │  - Distributes to sources     │
    └────┬─────────┬────────────┬───┘
         │         │            │
         ▼         ▼            ▼
    ┌────────┐ ┌─────────┐  ┌──────────┐
    │  S3    │ │Postgres │  │ClickHouse│
    │(Spark) │ │(JDBC)   │  │(Presto)  │
    └────────┘ └─────────┘  └──────────┘
```

---

## Trino: The Federated Query Engine

### What It Is

**Trino** = Distributed SQL query engine that:

1. **Federates** across multiple data sources
2. **Executes** queries in parallel
3. **Abstracts** connection details

### Architecture

```
┌─────────────────────────────────────────┐
│         Trino Coordinator               │
│  - Parses SQL                           │
│  - Plans query (query plan optimization)│
│  - Tracks workers                       │
└────────┬───────────────────────────────┘
         │ (distributes tasks)
    ┌────┴────────────────┐
    │                     │
┌───▼─────────────┐  ┌────▼──────────────┐
│ Trino Worker 1  │  │ Trino Worker 2    │
│ - Executes tasks│  │ - Executes tasks  │
│ - Reads sources │  │ - Reads sources   │
└─────────────────┘  └───────────────────┘
    ↓                     ↓
 Connectors to:        Connectors to:
 - Hive (S3/Metastore)  - PostgreSQL
 - ClickHouse           - Kafka
 - PostgreSQL           - Redis
 - MySQL, etc.          - etc.
```

In Data Forge, Trino runs as a **single container**, but principles are identical.

### Catalogs & Schemas

Trino exposes data sources as "catalogs":

```
trino> SHOW CATALOGS;
 Catalog
─────────
 hive      ← Hive Metastore (S3 via MinIO)
 postgres  ← PostgreSQL
 system    ← System tables
```

Within each catalog, multiple schemas:

```
hive (catalog)
├─ default (schema)
│  ├─ orders_deduped (table)
│  ├─ customers_processed (table)
│  └─ daily_revenue (table)
├─ silver (schema)
│  ├─ retail_star_schema (table)
└─ gold (schema)
   ├─ kpi_summary (table)
```

### Configuration

```yaml
# docker-compose.yml
trino:
  build:
    context: ./infra/trino
  environment:
    CATALOG_HIVE: "true" # Enable Hive connector
    HIVE_METASTORE_HOST: hive-metastore
    HIVE_METASTORE_PORT: "9083"
  volumes:
    - ./infra/trino/config/catalog:/etc/trino/catalog
    - ./infra/trino/config/config.properties:/etc/trino/config.properties
```

### Querying via Trino

```bash
# Connect to Trino CLI
docker compose exec trino trino

# Now in Trino REPL
trino> SELECT * FROM hive.default.orders_deduped LIMIT 5;

# Cross-catalog join
trino> SELECT
         h.order_id,
         p.customer_name
       FROM hive.default.orders_deduped h
       JOIN postgres.public.customers p
         ON h.customer_id = p.id;

# Aggregate query
trino> SELECT
         date_trunc('day', timestamp) AS day,
         COUNT(*) AS order_count,
         SUM(amount) AS revenue
       FROM hive.default.orders_deduped
       GROUP BY 1
       ORDER BY 2 DESC;
```

### Trino UI

Access: http://localhost:8080 (Trino Web UI)

- Active queries
- Completed queries + execution plans
- Worker status
- Catalog/schema browser

---

## ClickHouse: The Columnar Analytics Database

### What It Is

**ClickHouse** = Columnar OLAP database, optimized for fast aggregations on massive datasets.

### Columnar vs Row Storage

**Row Storage (Traditional DB)**:

```
Table: orders (3 columns, 10M rows)

File on disk:
[Row 1: order_id=1, customer_id=123, amount=50]
[Row 2: order_id=2, customer_id=456, amount=75]
[Row 3: order_id=3, customer_id=789, amount=100]
[...]

Query: SELECT SUM(amount) WHERE customer_id = 123
→ Scans 10M rows even though most don't match
→ Slow
```

**Columnar Storage (ClickHouse)**:

```
File on disk:
[Column: order_id]   [1, 2, 3, ...]
[Column: customer_id] [123, 456, 789, ...]
[Column: amount]      [50, 75, 100, ...]

Query: SELECT SUM(amount) WHERE customer_id = 123
→ Scans only customer_id and amount columns
→ Only reads matching rows (compressed)
→ Fast
```

### Advantages

| Use Case                    | Parquet/Row | ClickHouse   |
| --------------------------- | ----------- | ------------ |
| Analytics (SUM, AVG, COUNT) | Slow        | ⚡ Fast      |
| Specific column access      | OK          | ⚡ Excellent |
| Real-time dashboards        | Minutes     | ⚡ Seconds   |
| Full table scans            | OK          | Good         |
| Single row lookup           | ⚡ Fast     | Slow         |

### Architecture

```
┌──────────────────────────────────┐
│    ClickHouse Server             │
│                                  │
│  ┌──────────────────────────────┐│
│  │ MergeTree Engine             ││
│  │ - Stores data in columns    ││
│  │ - Compresses automatically  ││
│  │ - Indexes for fast queries  ││
│  └──────────────────────────────┘│
│  ┌──────────────────────────────┐│
│  │ Default Database             ││
│  │ ├─ orders (table)            ││
│  │ ├─ customers (table)         ││
│  │ └─ daily_revenue_mv (view)   ││
│  └──────────────────────────────┘│
└──────────────────────────────────┘
```

### In Data Forge

```yaml
clickhouse:
  build:
    context: ./infra/clickhouse
  environment:
    CLICKHOUSE_DB: default
    CLICKHOUSE_USER: default
    CLICKHOUSE_PASSWORD: ""
  volumes:
    - ./infra/clickhouse/config.xml:/etc/clickhouse-server/config.xml
    - ./infra/clickhouse/users.xml:/etc/clickhouse-server/users.xml
    - clickhouse_data:/var/lib/clickhouse
```

### Creating Tables in ClickHouse

```sql
-- Connect to ClickHouse
docker compose exec clickhouse clickhouse-client

-- Create table with MergeTree engine
CREATE TABLE orders (
    order_id Int64,
    customer_id Int64,
    amount Float64,
    status String,
    timestamp DateTime,
    year UInt16,
    month UInt8
)
ENGINE = MergeTree()
ORDER BY (customer_id, timestamp)  -- Primary key for fast lookup
PARTITION BY (year, month)          -- Partitions for pruning
;

-- Insert data from Spark/Trino job
-- (automated in Data Forge pipelines)
```

### Querying ClickHouse

```bash
# Connect
docker compose exec clickhouse clickhouse-client

# Queries
SELECT COUNT(*) FROM orders;

SELECT
    year,
    month,
    COUNT(*) as order_count,
    SUM(amount) as revenue
FROM orders
GROUP BY year, month
ORDER BY year DESC, month DESC;

-- Super fast even on billions of rows!
```

### Data Loading: Spark → ClickHouse

```python
# Spark job writes to ClickHouse
df = spark.read.parquet("s3a://silver/orders_deduped/")

df.write \
    .format("jdbc") \
    .option("url", "jdbc:clickhouse://clickhouse:8123/default") \
    .option("dbtable", "orders") \
    .option("user", "default") \
    .mode("overwrite") \
    .save()

# Or use Spark-ClickHouse connector for better performance
# (supports native binary format)
```

---

## Trino vs ClickHouse: When to Use Each

### Trino

**Use when**:

- Querying multiple sources (S3 + Postgres + etc.)
- Ad-hoc exploratory queries
- Complex joins across systems
- Federated analytics

**Example**:

```sql
-- Join data from S3, Postgres, and Kafka
SELECT h.order_id, p.customer_name, k.event_type
FROM hive.silver.orders h
JOIN postgres.public.customers p ON h.customer_id = p.id
JOIN hive.kafka.events k ON h.order_id = k.order_id;
```

### ClickHouse

**Use when**:

- Aggregation queries (SUM, AVG, COUNT GROUP BY)
- Time-series data
- Real-time dashboards
- Need sub-second response times

**Example**:

```sql
-- Real-time dashboard query (sub-second)
SELECT
    toDate(timestamp) AS day,
    status,
    COUNT(*) as count,
    SUM(amount) as revenue
FROM orders
WHERE timestamp >= now() - INTERVAL 30 DAY
GROUP BY day, status;
```

---

## Common Query Patterns

### Pattern 1: Real-Time Aggregation

```sql
-- ClickHouse: Daily revenue dashboard
SELECT
    toDate(timestamp) AS date,
    COUNT(DISTINCT customer_id) AS unique_customers,
    COUNT(*) AS orders,
    SUM(amount) AS revenue,
    AVG(amount) AS avg_order_value
FROM orders
WHERE toDate(timestamp) = today()
GROUP BY date;
```

### Pattern 2: Cohort Analysis

```sql
-- Trino: Customer lifecycle
SELECT
    YEAR(signup_date) AS cohort_year,
    COUNT(DISTINCT customer_id) AS customers,
    SUM(total_purchases) AS lifetime_value
FROM hive.gold.customer_360
GROUP BY YEAR(signup_date)
ORDER BY 1 DESC;
```

### Pattern 3: Time-Series Anomaly Detection

```sql
-- ClickHouse: Compare with 7-day average
SELECT
    toDateTime(timestamp) AS time,
    revenue,
    avg(revenue) OVER (
        ROWS BETWEEN 7 PRECEDING AND CURRENT ROW
    ) AS ma7,
    revenue / ma7 AS ratio
FROM revenue_by_hour
HAVING ratio > 1.5;  -- Alert if 50% above average
```

---

## Optimizing Query Performance

### Strategy 1: Use Partitioning

```sql
-- ❌ Slow: Scans all partitions
SELECT COUNT(*) FROM orders;

-- ✅ Fast: Only scans April 2026
SELECT COUNT(*) FROM orders
WHERE year = 2026 AND month = 4;
```

### Strategy 2: Use Columnar Projection

```sql
-- ❌ Slower: Unnecessary columns
SELECT * FROM orders
WHERE customer_id = 123;

-- ✅ Faster: Only needed columns
SELECT order_id, amount, timestamp
FROM orders
WHERE customer_id = 123;
```

### Strategy 3: Pre-Aggregate in Materialized Views

```sql
-- ClickHouse: Materialized view auto-updates
CREATE MATERIALIZED VIEW daily_revenue_mv
ENGINE = SummingMergeTree()
ORDER BY date
AS SELECT
    toDate(timestamp) AS date,
    COUNT(*) as orders,
    SUM(amount) as revenue
FROM orders
GROUP BY date;

-- Query the MV (instant)
SELECT * FROM daily_revenue_mv WHERE date = '2026-04-29';
-- vs
-- Query raw table (slower)
SELECT SUM(amount) FROM orders WHERE date(timestamp) = '2026-04-29';
```

### Strategy 4: Use Indexes

```sql
-- ClickHouse: Skip index for faster filtering
CREATE TABLE orders (
    order_id Int64,
    customer_id Int64,
    amount Float64,
    timestamp DateTime,
    INDEX idx_customer (customer_id) TYPE bloom_filter
)
ENGINE = MergeTree()
ORDER BY (timestamp)
;
```

---

## Troubleshooting Query Engines

### Trino: Query Timeout

```bash
# Check Trino logs
docker compose logs trino

# Check query status via UI
http://localhost:8080

# Increase timeout
# (in config, restart Trino)
```

### Trino: Catalog Not Found

```bash
# Check if connector is registered
curl http://localhost:8080/ui/api/connectors

# Check if Hive Metastore is running and healthy
docker compose logs hive-metastore
docker compose exec hive-metastore hive
```

### ClickHouse: Out of Memory

```bash
# Check memory usage
docker compose exec clickhouse clickhouse-client -q "
    SELECT
        query_duration_ms,
        memory_usage,
        query
    FROM system.query_log
    ORDER BY memory_usage DESC
    LIMIT 10
"

# Reduce batch size or use LIMIT
```

### ClickHouse: Slow Insert

```bash
# Check insert performance
OPTIMIZE TABLE orders;  -- Merge parts, optimize compression

-- Use batch inserts (not row-by-row)
-- Use native format (binary) not JSON
```

---

## Quick Reference: Query Patterns

| Query Type                      | Best Engine          | Why                    |
| ------------------------------- | -------------------- | ---------------------- |
| KPI Dashboard (SUM, COUNT, AVG) | ClickHouse           | Columnar aggregation   |
| Multi-source join (S3 + DB)     | Trino                | Federated querying     |
| Time-series anomaly             | ClickHouse           | Sub-second aggregation |
| Ad-hoc exploration              | Trino                | Flexible, schema-less  |
| Fact table snapshot             | ClickHouse           | Denormalized, fast     |
| Dimension lookup                | Postgres (via Trino) | Small, normalized      |

---

## Next Steps

✅ Understand: Trino federates queries across multiple sources  
✅ Understand: ClickHouse is columnar, optimized for analytics  
✅ Understand: When to use each engine

**When ready**, move to → **Layer 7: Orchestration (Airflow)**

This is how you schedule and monitor all these pipelines.
