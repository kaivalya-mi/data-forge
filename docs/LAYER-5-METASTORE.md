# Layer 5: Metadata Catalog — Hive Metastore & Table Discovery

> **Your mission**: Understand how metadata is centralized so every tool (Spark, Trino, ClickHouse) can find and understand tables.

---

## The Core Problem Metastore Solves

### Without Metastore (Chaos)

```
Spark: "Table 'orders' is at s3a://silver/orders/"
Trino: "Where's the 'orders' table definition?"
ClickHouse: "Is there schema somewhere?"
Data Analyst: "How many columns? What are the types?"

RESULT: Data fragmentation, confusion, siloed tools
```

### With Metastore (Single Source of Truth)

```
Metastore Registry:
- Table 'orders'
  - Location: s3a://silver/orders/
  - Schema: order_id (BIGINT), customer_id (BIGINT), amount (DOUBLE)
  - Partitions: year, month, day
  - Format: Parquet
  - Owner: data-engineering

Spark, Trino, ClickHouse all query metastore:
"What's the schema for 'orders'?"
→ Metastore: "[order_id BIGINT, customer_id BIGINT, amount DOUBLE]"
→ All tools understand instantly
```

---

## What is Hive Metastore?

### Conceptually

**Hive Metastore** = Centralized database storing table metadata.

It answers:

- "What tables exist?"
- "What's the schema (columns, types)?"
- "Where's the data (S3 path)?"
- "How's it partitioned?"
- "What format (Parquet, ORC, CSV)?"

### Architecture

```
┌─────────────────────────────────────────────────┐
│          Hive Metastore Service                 │
│                                                 │
│  ┌───────────────────────────────────────────┐ │
│  │  PostgreSQL Backend Database              │ │
│  │  (stores table definitions, partitions)   │ │
│  │                                           │ │
│  │  TABLES:                                  │ │
│  │  ├─ order_id (INT)                       │ │
│  │  ├─ customer_id (INT)                    │ │
│  │  ├─ amount (DOUBLE)                      │ │
│  │  └─ location = s3://silver/orders/       │ │
│  │                                           │ │
│  │  PARTITIONS:                              │ │
│  │  ├─ year=2026/month=04/day=29/           │ │
│  │  └─ year=2026/month=04/day=30/           │ │
│  └───────────────────────────────────────────┘ │
└────────────┬──────────────────────────────────┘
             │ (queries via Thrift protocol)
     ┌───────┼────────┐
     ↓       ↓        ↓
  Spark    Trino   ClickHouse
 "SELECT * FROM orders"
 → Metastore: "orders is at s3://silver/orders/"
 → Each tool reads Parquet
```

### In Data Forge

```yaml
# docker-compose.yml
hive-metastore:
  build:
    context: ./infra/hive-metastore
  environment:
    SERVICE_NAME: hiveserver2
    HIVE_CUSTOM_CONF_DIR: /opt/hive/config
    DATABASE_HOST: postgres # Uses postgres for backend
    DATABASE_NAME: metastore
    DATABASE_USER: hive
    DATABASE_PASSWORD: hive
```

Hive Metastore runs as a service that Spark, Trino connect to via **Thrift RPC**.

---

## Metadata Hierarchy: Catalog → Database → Table → Partitions

### Level 1: Catalog

```
spark_catalog (default)
├─ default
├─ silver
└─ gold
```

### Level 2: Database (Schema)

```
spark_catalog.default
├─ orders_raw
├─ customers_raw
├─ orders_deduped
└─ daily_revenue
```

### Level 3: Table

```
spark_catalog.default.orders_deduped
├─ Schema: [order_id BIGINT, customer_id BIGINT, amount DOUBLE]
├─ Location: s3a://silver/orders_deduped/
├─ Format: PARQUET
└─ Properties: {"owner": "data-eng", "created_at": "2026-04-29"}
```

### Level 4: Partitions

```
spark_catalog.default.orders_deduped
├─ Partition: year=2026, month=04, day=29
│  └─ Path: s3a://silver/orders_deduped/year=2026/month=04/day=29/
├─ Partition: year=2026, month=04, day=30
│  └─ Path: s3a://silver/orders_deduped/year=2026/month=04/day=30/
└─ Partition: year=2026, month=05, day=01
   └─ Path: s3a://silver/orders_deduped/year=2026/month=05/day=01/
```

---

## Creating Tables in Hive Metastore

### Method 1: Spark SQL (Recommended for Data Forge)

```python
from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("CreateTable") \
    .enableHiveSupport() \
    .getOrCreate()

# Read raw Parquet from bronze
df = spark.read.parquet("s3a://bronze/kafka/orders/")

# Register as managed table in Hive
df.write \
    .mode("overwrite") \
    .option("path", "s3a://silver/orders_deduped/") \
    .option("header", "true") \
    .partitionBy("year", "month") \
    .saveAsTable("default.orders_deduped")

# Now Trino, ClickHouse can query it!
```

### Method 2: Spark SQL DDL

```python
spark.sql("""
    CREATE TABLE IF NOT EXISTS default.orders_deduped
    (
        order_id BIGINT,
        customer_id BIGINT,
        amount DOUBLE,
        status STRING,
        year INT,
        month INT,
        day INT
    )
    USING PARQUET
    PARTITIONED BY (year, month, day)
    LOCATION 's3a://silver/orders_deduped/'
""")
```

### Method 3: Iceberg (Advanced)

For time-travel + schema evolution:

```python
spark.sql("""
    CREATE TABLE IF NOT EXISTS default.orders_iceberg
    USING ICEBERG
    LOCATION 's3a://silver/orders_iceberg/'
    AS SELECT * FROM default.orders_deduped
""")

# Now can query point-in-time:
spark.sql("SELECT * FROM default.orders_iceberg VERSION AS OF 123")
```

---

## Metadata in Data Forge Workflow

### Step 1: Data Generator → Postgres

```
Data Generator writes:
INSERT INTO orders VALUES (1, 123, 99.99, 'PENDING');
```

Metadata in Postgres:

```sql
SELECT * FROM information_schema.columns
WHERE table_name = 'orders';
-- order_id | bigint
-- customer_id | bigint
-- amount | numeric
-- status | varchar
```

### Step 2: Debezium → Kafka

```
Debezium captures change
Publishes to: db.public.orders.changelog
Schema Registry stores: orders-value (Avro schema)
```

Metadata in Schema Registry:

```json
{
  "fields": [
    { "name": "order_id", "type": "long" },
    { "name": "customer_id", "type": "long" },
    { "name": "amount", "type": "double" },
    { "name": "status", "type": "string" }
  ]
}
```

### Step 3: Spark Bronze → Silver

```python
# Spark reads changelog from Kafka
# Applies deduplication logic
# Writes to MinIO silver
df.write.parquet("s3a://silver/orders_deduped/")

# Registers table in Hive Metastore
df.write.mode("overwrite").saveAsTable("default.orders_deduped")
```

Metadata in Hive Metastore:

```sql
DESCRIBE default.orders_deduped;
-- order_id        | BIGINT
-- customer_id     | BIGINT
-- amount          | DOUBLE
-- status          | STRING
-- year            | INT
-- month           | INT
```

### Step 4: Trino Queries Silver

```sql
-- Trino queries Metastore for table location
SELECT * FROM hive.default.orders_deduped
WHERE year = 2026 AND month = 04;

-- Trino:
-- 1. Queries Hive Metastore: "Where's orders_deduped?"
-- 2. Gets: s3a://silver/orders_deduped/year=2026/month=04/
-- 3. Reads Parquet directly from MinIO
-- 4. Returns results
```

### Step 5: ClickHouse Sink

```sql
-- Spark job exports to ClickHouse
spark.sql("SELECT * FROM default.orders_deduped") \
    .write.format("jdbc") \
    .option("url", "jdbc:clickhouse://clickhouse:8123/default") \
    .option("dbtable", "orders") \
    .mode("overwrite") \
    .save()

-- ClickHouse now has its own schema
-- (separate from Hive Metastore, optimized for analytics)
```

---

## Querying Hive Metastore

### Via Spark SQL

```python
spark = SparkSession.builder.enableHiveSupport().getOrCreate()

# List databases
spark.sql("SHOW DATABASES").show()

# List tables in database
spark.sql("SHOW TABLES IN default").show()

# Describe table
spark.sql("DESCRIBE FORMATTED default.orders_deduped").show()

# Describe partition
spark.sql("SHOW PARTITIONS default.orders_deduped").show()

# Query table
spark.sql("SELECT * FROM default.orders_deduped LIMIT 10").show()
```

### Via Hive CLI

```bash
# Connect to Hive
docker compose exec hive-metastore hive

# In Hive REPL
hive> SHOW DATABASES;
hive> USE default;
hive> SHOW TABLES;
hive> DESCRIBE orders_deduped;
hive> SELECT COUNT(*) FROM orders_deduped;
```

### Via Trino

```bash
# Trino can query Hive Metastore catalog
docker compose exec trino trino

# In Trino REPL
trino> SHOW SCHEMAS FROM hive;
trino> SHOW TABLES FROM hive.default;
trino> DESCRIBE hive.default.orders_deduped;
trino> SELECT * FROM hive.default.orders_deduped LIMIT 10;
```

---

## Table Formats: Parquet vs ORC vs Delta vs Iceberg

### Parquet (Most Common in Data Forge)

**Format**: Columnar, compressed, efficient for analytics

```python
df.write.format("parquet") \
    .mode("overwrite") \
    .partitionBy("year", "month") \
    .save("s3a://silver/orders/")
```

**Pros**: Fast, widely supported  
**Cons**: No transactions, schema changes tricky

### ORC (Optimized Row Columnar)

**Format**: Columnar like Parquet, with built-in compression

```python
df.write.format("orc") \
    .mode("overwrite") \
    .partitionBy("year", "month") \
    .save("s3a://silver/orders/")
```

**Pros**: Smaller files, good for Hive  
**Cons**: Less ecosystem support

### Delta Lake (Lakehouse Format)

**Format**: Parquet + transaction log

```python
spark.sql("""
    CREATE TABLE IF NOT EXISTS default.orders_delta
    USING DELTA
    LOCATION 's3a://silver/orders_delta/'
    AS SELECT * FROM bronze_table
""")

# Features: ACID transactions, time travel, schema enforcement
```

**Pros**: ACID, schema enforcement, time travel  
**Cons**: More overhead

### Apache Iceberg (Modern Lakehouse)

**Format**: Parquet + metadata layer

```python
spark.sql("""
    CREATE TABLE IF NOT EXISTS default.orders_iceberg
    USING ICEBERG
    LOCATION 's3a://silver/orders_iceberg/'
""")

# Features: ACID, time travel, spec-compliant
```

**Pros**: Best performance, spec-based, multi-engine support  
**Cons**: Newer, less mature

---

## Data Governance: Table Properties

Add metadata to tables for governance:

```python
spark.sql("""
    CREATE TABLE default.orders_deduped USING PARQUET
    LOCATION 's3a://silver/orders_deduped/'
    TBLPROPERTIES (
        'owner' = 'data-engineering',
        'description' = 'Deduplicated orders from CDC',
        'created_date' = '2026-04-29',
        'sla_hours' = '4',
        'pii_columns' = 'customer_id,email',
        'lineage' = 'Postgres → Kafka → Spark → MinIO'
    )
""")

# Query properties
spark.sql("DESCRIBE FORMATTED default.orders_deduped").show()
```

---

## Partitioning Strategy

### Why Partition?

```
Without partitioning:
- Query: SELECT * FROM orders WHERE year=2026 AND month=04
- Spark: Reads ALL years, ALL months (100 GB)

With partitioning:
- Spark: Reads ONLY year=2026/month=04 (1 GB)
- 100x faster!
```

### Best Practices

```python
# ✅ Good: Partition by date (high cardinality)
df.write.partitionBy("year", "month", "day").parquet(...)

# ✅ Good: Partition by natural business keys
df.write.partitionBy("country", "customer_segment").parquet(...)

# ❌ Bad: Partition by low cardinality (creates too many small files)
df.write.partitionBy("gender", "is_active").parquet(...)
# Result: 2 × 2 = 4 partitions with 100GB each (wasted)

# ❌ Bad: Don't over-partition
df.write.partitionBy("year", "month", "day", "hour", "minute").parquet(...)
# Result: 10000s of tiny partitions (slow metadata operations)
```

---

## Troubleshooting Metastore Issues

### Table not found

```bash
# Check if table exists in metastore
spark.sql("SHOW TABLES IN default").show()

# If not, re-register it
df = spark.read.parquet("s3a://silver/orders/")
df.write.mode("overwrite").saveAsTable("default.orders_deduped")
```

### Partition mismatch

```bash
# Check registered partitions
spark.sql("SHOW PARTITIONS default.orders_deduped").show()

# Rebuild partition metadata (if partitions exist on disk but not in metastore)
spark.sql("MSCK REPAIR TABLE default.orders_deduped")

# This scans S3 and re-registers missing partitions (can be slow)
```

### Schema mismatch

```bash
# Hive thinks different schema than actual files
# Fix: Drop and recreate table
spark.sql("DROP TABLE default.orders_deduped")

df = spark.read.parquet("s3a://silver/orders/")
df.write.mode("overwrite").saveAsTable("default.orders_deduped")
```

### Metastore connection timeout

```bash
# Check if Metastore service is running
docker compose logs hive-metastore

# Check network connectivity
docker compose exec spark ping hive-metastore
docker compose exec spark telnet hive-metastore 9083
```

---

## Quick Reference

| Component          | Role                                               |
| ------------------ | -------------------------------------------------- |
| **Hive Metastore** | Central registry of table definitions              |
| **Catalog**        | Top-level namespace (spark_catalog)                |
| **Database**       | Collection of tables (default, silver, gold)       |
| **Table**          | Named dataset with schema, location, format        |
| **Partition**      | Physical chunk of table data (year=2026/month=04/) |
| **Metadata**       | Schema, location, format, properties of table      |
| **Parquet**        | Columnar file format (most common)                 |
| **Iceberg**        | Modern lakehouse format with ACID transactions     |

---

## Next Steps

✅ Understand: Metastore is centralized table registry  
✅ Understand: All tools query Metastore for schema, location  
✅ Understand: Partitioning is critical for query performance  
✅ Understand: Different table formats (Parquet, Delta, Iceberg)

**When ready**, move to → **Layer 6: Query Engines (Trino & ClickHouse)**

This is how analysts run fast SQL queries on the data lake.
