# 🎓 Data Forge: Complete Intuitive Guide

**Goal of this guide**: Understand what each piece does, why it exists, and how they work together—without needing a PhD in data engineering.

---

## 🎯 The Big Picture: What is Data Forge?

Imagine you work at an e-commerce company (think Amazon or Shopify). Every day:

- Customers place orders
- Inventory changes
- Shipments happen
- Customer interactions are tracked

You need to:

1. **Capture** all these events (real-time)
2. **Store** them reliably (not lose data)
3. **Process** them (clean, transform, analyze)
4. **Visualize** insights (dashboards, reports)
5. **Predict** patterns (machine learning)

**Data Forge** is a working model of this entire process. It's like a **gym for data engineers**—you get to build and run a real data platform on your laptop.

---

## 🧩 The 8 Layers Explained (Simplest to Most Complex)

Think of data flowing through layers, like water through a multi-level fountain:

```
┌─────────────────────────────────────────────────────────┐
│                                                         │
│  LAYER 8: VISUALIZATION                                 │
│  (Superset, Dashboards)  ← "Pretty charts for humans"   │
│                                                         │
│  LAYER 7: ORCHESTRATION                                 │
│  (Airflow) ← "When to run things"                        │
│                                                         │
│  LAYER 6: QUERY ENGINES                                 │
│  (Trino, Spark SQL) ← "Ask questions of your data"       │
│                                                         │
│  LAYER 5: METADATA & CATALOG                            │
│  (Hive Metastore) ← "Where is everything?"               │
│                                                         │
│  LAYER 4: COMPUTE                                       │
│  (Apache Spark) ← "Transform & process data"             │
│                                                         │
│  LAYER 3: CDC & STREAMING TRANSPORT                      │
│  (Debezium, Kafka) ← "Move events around"                │
│                                                         │
│  LAYER 2: STORAGE                                        │
│  (MinIO, ClickHouse) ← "Where data lives"                │
│                                                         │
│  LAYER 1: SOURCES                                        │
│  (PostgreSQL, Data Generator) ← "Where data comes from"  │
│                                                         │
└─────────────────────────────────────────────────────────┘
```

---

## 📚 Layer-by-Layer Deep Dive

### LAYER 1: SOURCES — Where Data Comes From

#### PostgreSQL (The Production Database)

**What it is**: A traditional SQL database. Think of it as an Excel spreadsheet on steroids.

**Why it's here**:

- Simulates a real e-commerce database
- Stores current state: orders, customers, inventory, shipments
- Real companies have these (MySQL, Oracle, Postgres, SQL Server)

**What lives in it**:

```
Database: "retail"
├─ orders          (100,000 rows) → Each row is one order
├─ customers       (10,000 rows)  → Who placed orders
├─ inventory       (5,000 rows)   → What's in stock
├─ shipments       (50,000 rows)  → Where orders went
└─ interactions    (1,000,000s)   → Clicks, views, etc
```

**Real-world example**: When you buy on Amazon:

- Your order gets inserted into their Postgres database
- Inventory gets decremented
- A shipment row is created
- These changes eventually flow to analytics

#### Data Generator (The Fake Shopify)

**What it is**: A Python program that generates realistic e-commerce data.

**Why it's here**:

- Instead of waiting for real customers, we generate fake ones
- Lets you learn on realistic data without privacy concerns
- Runs continuously, creating orders every second

**What it does**:

```
Every 100ms:
  ├─ Creates fake customer
  ├─ Publishes order to Kafka
  ├─ Updates Postgres
  ├─ Sends inventory changes
  └─ Creates shipment events
```

---

### LAYER 2: STORAGE — Where Data Lives

Think of three warehouses for different purposes:

#### PostgreSQL (OLTP = Online Transactional Processing)

**Use case**: Fast, small updates (registration, checkout, profile changes)

```
Good for:        Bad for:
✓ Single order   ✗ "Show me all orders from 2024"
✓ 1 lookup       ✗ "Calculate revenue by region"
✓ Fast writes    ✗ "Historical analysis"
```

**Speed**: 1-10ms per query. Optimized for "get me this one thing NOW"

---

#### MinIO (Data Lake = S3-Compatible Object Storage)

**What it is**: A "file system in the cloud" for your laptop. Like Google Drive but for data engineers.

**Why it's here**:

- Data lakes are the modern way to store massive datasets
- Unlike Postgres (structured rows), MinIO stores files: Parquet, CSV, JSON, etc.
- Scales to petabytes (Postgres gets slow at terabytes)

**What lives in it**:

```
s3://data-forge/
├─ bronze/          ← Raw data (unfiltered)
│  ├─ orders/2024/01/01/ → All order events, as-is
│  ├─ inventory/    → Raw inventory events
│  └─ customers/    → Raw customer records
│
├─ silver/          ← Cleaned data (business logic applied)
│  ├─ retail_star_schema/  → Dimensional model (for analytics)
│  └─ customer_segments/   → Customer groups
│
└─ gold/            ← Business-ready data
   ├─ dashboards/   → Pre-aggregated for BI tools
   └─ ml_features/  → Features for machine learning
```

**Bronze-Silver-Gold Medallion Architecture**:

```
Raw Events         Clean Tables         Business Ready
(Bronze)           (Silver)             (Gold)
   ↓                  ↓                    ↓
Kafka Events    →  Spark Transforms   →  BI / ML
 (messy)         (apply business       (polished)
                  rules, join tables)
```

**Speed**: 100ms - seconds per query. Optimized for "give me everything matching this pattern"

---

#### ClickHouse (Analytics Database = OLAP)

**What it is**: A specialized database designed for answering business questions FAST.

**Why it's here**:

- PostgreSQL = "Give me this order"
- ClickHouse = "What were total sales by region in Q4?" (1 second, not 10 minutes)
- Compressed 100x smaller than Postgres
- Answers aggregate queries instantly

**What lives in it**:

```
ClickHouse::database retail_analytics
├─ orders_events         (100M rows) → All historical orders
├─ customer_metrics      (1M rows)   → RFM scores, lifetime value
├─ inventory_snapshots   (10B rows)  → Time series of stock levels
└─ revenue_by_month      (24 rows)   → Pre-aggregated monthly totals
```

**Speed**: 10-100ms per query. Optimized for "analyze patterns across millions of rows"

**Why different from Postgres?**:

```
PostgreSQL (Row-oriented)     ClickHouse (Column-oriented)
┌───┬───┬───┬───┐             ┌──────────┐
│ 1 │ 2 │ 3 │ 4 │ Row 1       │ 1 5 9 13 │ Column 1 (orders)
├───┼───┼───┼───┤             ├──────────┤
│ 5 │ 6 │ 7 │ 8 │ Row 2       │ 2 6 10..│ Column 2 (date)
├───┼───┼───┼───┤             ├──────────┤
│ 9 │10 │11 │12 │ Row 3       │ 3 7 11..│ Column 3 (amount)
├───┼───┼───┼───┤             └──────────┘
│13 │14 │15 │16 │ Row 4
└───┴───┴───┴───┘

Query: "Sum of column 3"      Query: "Sum of column 3"
→ Read ALL data (all 16)      → Read ONLY column 3 (4 values)
→ Slow                        → Fast!
```

---

### LAYER 3: CDC & STREAMING — Moving Events Around

#### Apache Kafka (The Event Highway)

**What it is**: A message broker. Think of it as the post office of your data platform.

**Why it's here**:

- Decouples producers from consumers (like email)
- Enables real-time processing
- Provides replay capability (like DVR for events)
- Scales to millions of events per second

**Real-world analogy**:

```
WITHOUT Kafka (Chaos):
Generator → Postgres
Generator → MinIO
Generator → ClickHouse
Generator → Spark
Postgres → Spark
Spark → MinIO
Spark → ClickHouse
↓ Add one more service? → Update everything!

WITH Kafka (Order):
All producers → Kafka Topics → All consumers pick what they need
Add 10 more consumers? → Kafka doesn't care!
```

**What lives in it**:

```
Kafka Cluster has TOPICS:
├─ orders           → Every time an order is placed
├─ inventory        → Every time stock changes
├─ customers        → Every time a customer is created
├─ shipments        → Every time something ships
└─ interactions     → Every time a customer clicks, views, etc
```

**How Kafka works**:

```
TIME ──────────────────────────────→

Topic: orders
┌──────┬──────┬──────┬──────┬──────┐
│ Evt1 │ Evt2 │ Evt3 │ Evt4 │ Evt5 │  ← Immutable log
└──────┴──────┴──────┴──────┴──────┘
  ▲
Offset 0 (beginning)
  ↓
Consumer A reads from offset 0 → Sees all events
Consumer B reads from offset 3 → Sees only Evt4, Evt5 (others already processed)
Consumer C reads from offset 0 → Sees all events (independent of A, B)

KEY INSIGHT: Multiple consumers can read the same events at different speeds!
```

**Partitions** (for speed):

```
Topic: orders (1,000 events/second)

If 1 partition:    If 3 partitions:
[1,2,3,4,5...]     [1,4,7...]
Sequential         [2,5,8...]     ← Parallel processing!
Slow               [3,6,9...]
```

---

#### Debezium (The Database Spy)

**What it is**: Watches a PostgreSQL database for changes and streams them to Kafka.

**Why it's here**:

- Captures changes in real-time (not batch exports)
- Source of truth for CDC (Change Data Capture)
- Like having a surveillance camera on your production DB

**How it works**:

```
PostgreSQL Database         Debezium         Kafka
┌──────────────┐           ┌────────┐      ┌──────┐
│ INSERT order │ ──watch→  │ Capture│ ──→ │orders│
│ DELETE order │           │        │      │topic │
│ UPDATE stock │           └────────┘      └──────┘
└──────────────┘

Event sent to Kafka:
{
  "op": "c",  // c = create, u = update, d = delete
  "before": null,
  "after": {
    "id": 12345,
    "customer_id": 999,
    "total": 99.99
  },
  "source": {
    "table": "orders",
    "timestamp_ms": 1704067200000
  }
}
```

---

#### Schema Registry (The Data Dictionary)

**What it is**: Defines what fields each Kafka message should have.

**Why it's here**:

- Prevents garbage data from flowing through Kafka
- Like a contract: "Orders must have id, customer_id, total"
- Handles schema evolution: "We added a field; old and new systems still work"

**Example**:

```
Schema for "orders" topic:
{
  "name": "Order",
  "fields": [
    {"name": "order_id", "type": "long"},
    {"name": "customer_id", "type": "long"},
    {"name": "total", "type": "double"},
    {"name": "timestamp", "type": "long"}
  ]
}

Kafka will reject any message that doesn't match this.
```

---

### LAYER 4: COMPUTE — Transform & Process Data

#### Apache Spark (The Data Engine)

**What it is**: A distributed computing framework. Like a supercomputer that processes data in parallel.

**Why it's here**:

- Transforms raw events into business-ready tables
- Joins different data sources (orders + customers + inventory)
- Runs complex calculations efficiently
- Fault-tolerant (if one node fails, others continue)

**What it does**:

```
Raw Kafka Events              Spark Job              Clean Tables
┌─────────────────┐          ┌────────────┐       ┌──────────────┐
│ order_created   │ ──read──→ │            │       │ DIM_ORDERS   │
│ customer_joined │           │  Spark     │ ──→   │ FACT_ORDERS  │
│ stock_changed   │ ──read──→ │  Process   │       │ DIM_CUSTOMERS│
│ shipment_ready  │           │            │       └──────────────┘
└─────────────────┘           └────────────┘
                                   │
                              (Deduplicates,
                               Joins tables,
                               Handles late data,
                               Converts to Parquet)
```

**Example Spark transformation**:

```python
# Read raw orders from Kafka
orders = spark.readStream.format("kafka")\
  .option("kafka.bootstrap.servers", "kafka:9092")\
  .option("subscribe", "orders")\
  .load()

# Parse JSON
orders_parsed = orders.select(
  from_json(col("value"), schema).alias("data")
).select("data.*")

# Deduplicate by order_id
orders_dedupe = orders_parsed.dropDuplicates(["order_id"])

# Write to MinIO as Parquet (bronze layer)
orders_dedupe.writeStream\
  .format("parquet")\
  .option("path", "s3a://data-forge/bronze/orders/")\
  .option("checkpointLocation", "s3a://data-forge/checkpoints/orders")\
  .start()

# Result: Orders are now clean, deduplicated, and stored as files
```

**Partitioning** (speed through parallelization):

```
1 Machine: Process 1 billion rows
1 day of compute time

16 Machines: Process 1 billion rows (divided into 16 chunks)
4 hours of compute time (16x faster!)

Spark handles this automatically.
```

**Processing Patterns**:

1. **Batch Processing** (historical data):

   ```python
   # Process all data from 2024
   spark.read.parquet("s3://bronze/orders/2024/*").collect()
   ```

2. **Streaming** (real-time):
   ```python
   # Process events as they arrive in Kafka
   spark.readStream.format("kafka").load()
   ```

---

### LAYER 5: METADATA & CATALOG — Where is Everything?

#### Hive Metastore (The Phonebook)

**What it is**: A catalog of all tables, columns, and their locations.

**Why it's here**:

- Without it: "Where are customer records stored? MinIO? ClickHouse? Which path?"
- With it: Ask once, get answer: "SELECT \* FROM customers"

**What it knows**:

```
Table: orders
├─ Location: s3://data-forge/silver/orders/
├─ Format: Parquet
├─ Columns:
│  ├─ order_id (long)
│  ├─ customer_id (long)
│  ├─ total (decimal)
│  └─ created_at (timestamp)
├─ Partitions: year, month, day
└─ Owner: spark

Table: customers
├─ Location: s3://data-forge/silver/customers/
├─ Format: Parquet
├─ Columns: ...
```

**How it helps**:

```
WITHOUT Hive Metastore:
Analyst: "Where's the orders table?"
Engineer: "MinIO at s3://data-forge/silver/orders_v2_final_fix/"
Analyst: "What columns does it have?"
Engineer: "Let me check... order_id, cust_id, price... wait is it price or total?"

WITH Hive Metastore:
Analyst: SELECT * FROM orders
↓ (Hive looks it up, finds location, columns, type info)
↓ (Query engine reads from correct location)
Result: data
```

---

### LAYER 6: QUERY ENGINES — Ask Questions

#### Trino (The SQL Engine for Everything)

**What it is**: A query engine that can query data across multiple systems from one place.

**Why it's here**:

- Query MinIO, ClickHouse, PostgreSQL from one SQL command
- Don't need to know WHERE data is; just ask
- Federated queries (join data across systems)

**Example**:

```sql
-- One query, three different systems
SELECT
  o.order_id,
  c.customer_name,
  o.total,
  inv.stock_level
FROM
  miniodata.bronze.orders o           ← From MinIO (data lake)
  JOIN postgres.public.customers c    ← From PostgreSQL (source DB)
  JOIN clickhouse.analytics.inventory inv  ← From ClickHouse
WHERE o.created_at > '2024-01-01'
```

**Speed Comparison**:

```
PostgreSQL: 10 seconds (can't handle volume)
ClickHouse: 1 second (optimized for analytics)
Trino: 2 seconds (query all three + orchestrate)
```

#### Spark SQL (The Distributed SQL Engine)

**What it is**: Like Trino but also handles massive transformations.

**Why it's here**:

- Interactive queries on huge datasets
- Can write transformations in SQL instead of Python
- Shares Hive Metastore catalog with Trino

**Example**:

```sql
-- Create a new silver-layer table
CREATE TABLE silver.retail_star_schema AS
SELECT
  DATE_TRUNC('day', o.created_at) as order_date,
  c.segment,
  COUNT(DISTINCT o.order_id) as order_count,
  SUM(o.total) as daily_revenue,
  AVG(o.total) as avg_order_value
FROM bronze.orders o
JOIN silver.customers c ON o.customer_id = c.customer_id
GROUP BY 1, 2
```

---

### LAYER 7: ORCHESTRATION — When to Run Things

#### Apache Airflow (The Scheduler)

**What it is**: A workflow orchestration tool. Like a project manager for data pipelines.

**Why it's here**:

- Schedules jobs to run at specific times
- Handles dependencies (don't start B until A completes)
- Retries on failure
- Monitoring and alerting

**Real-world example**:

```
Daily Workflow:
1. 12:00am - Start Data Generator
2. 12:30am - Wait for ≥10,000 events in Kafka
3. 1:00am  - Run Spark jobs
   ├─ Load bronze (raw) layer
   ├─ Transform to silver (clean) layer
   └─ Aggregate to gold (summary) layer
4. 2:00am  - Sync ClickHouse from silver tables
5. 3:00am  - Run data quality checks
6. 4:00am  - Alert if checks fail
7. 5:00am  - Send email report
```

**Airflow DAG** (Directed Acyclic Graph):

```
            Start
             │
             ↓
      Generate Data
             │
             ↓
      Wait for Kafka
             │
             ├──────────┬──────────┐
             ↓          ↓          ↓
         Load Bronze  (parallel)  (parallel)
         Load Bronze
             │          │          │
             └──────────┼──────────┘
                        ↓
                Transform Silver
                        ↓
                Aggregate Gold
                        ↓
                Quality Checks
                        ↓
                Sync ClickHouse
                        ↓
                    Success ✓
```

**Airflow Components**:

- **DAG**: Workflow definition (what to run)
- **Task**: One step (e.g., "load bronze")
- **Operator**: How to execute (BashOperator, SparkOperator, PythonOperator)
- **Scheduler**: Decides when to run
- **Web UI**: Monitor progress

---

### LAYER 8: VISUALIZATION — Pretty Charts for Humans

#### Apache Superset (The Dashboard Tool)

**What it is**: A BI (Business Intelligence) tool. Drag-and-drop dashboards.

**Why it's here**:

- Non-technical users can create charts
- Connects to ClickHouse, MinIO, Postgres, Trino
- Drill-down capabilities (click "Q1" → see months → see days)

**Example Dashboard**:

```
┌─────────────────────────────────────────────────────────┐
│  Retail Metrics Dashboard                               │
├─────────────────────────────────────────────────────────┤
│                                                         │
│  ┌──────────────┐  ┌──────────────┐  ┌──────────────┐ │
│  │ Revenue      │  │ Orders       │  │ Avg Order    │ │
│  │ $1.2M        │  │ 45,231       │  │ $27.50       │ │
│  └──────────────┘  └──────────────┘  └──────────────┘ │
│                                                         │
│  ┌────────────────────────────────────────────────┐   │
│  │ Revenue Trend (Last 90 days)                   │   │
│  │        ╱╲        ╱╲                            │   │
│  │   ╱╲╱  ╲╱╲╱╲╱  ╱  ╲╱╲                         │   │
│  └────────────────────────────────────────────────┘   │
│                                                         │
│  ┌──────────────┐  ┌──────────────┐                   │
│  │ Top Products │  │ Customer     │                   │
│  │ 1. Widget A  │  │ Segments     │                   │
│  │ 2. Widget B  │  │ • VIP: 10%   │                   │
│  │ 3. Widget C  │  │ • Loyal: 35% │                   │
│  └──────────────┘  └──────────────┘                   │
└─────────────────────────────────────────────────────────┘
```

#### JupyterLab (The Notebook for Exploration)

**What it is**: Interactive coding environment. Like a smart notepad for data scientists.

**Why it's here**:

- Experiment without writing production code
- Visualize data, create plots
- Mix code, markdown, and output
- Quick prototyping before Spark jobs

**Example Notebook**:

```python
# Cell 1: Load data
import pandas as pd
df = spark.sql("SELECT * FROM gold.daily_revenue LIMIT 100").toPandas()

# Cell 2: Plot
df.plot(x='order_date', y='revenue', kind='line')
plt.show()
# Output: Beautiful chart

# Cell 3: Analyze
print(f"Average daily revenue: ${df['revenue'].mean()}")
# Output: Average daily revenue: $15,234
```

---

## 🔄 How Data Flows End-to-End

Let's follow one customer order through the entire system:

```
STEP 1: CREATION (Source)
├─ Customer places order on fake Shopify
└─ Data Generator creates event
   {order_id: 12345, customer_id: 999, total: $49.99}

STEP 2: STREAMING (Kafka)
├─ Event published to kafka.orders topic
├─ Schema Registry validates it matches the schema
├─ Debezium watches PostgreSQL, publishes order INSERT
└─ Event sits in Kafka (immutable log)

STEP 3: CAPTURE (Spark)
├─ Spark Streaming reads from kafka.orders topic
├─ Deduplicates (if same event arrives twice)
└─ Writes raw data to MinIO (s3://bronze/orders/)

STEP 4: TRANSFORMATION (Spark Batch)
├─ Airflow triggers daily Spark job
├─ Reads bronze/orders/
├─ Joins with bronze/customers/
├─ Enriches with location, segment data
└─ Writes cleaned data to MinIO (s3://silver/orders/)

STEP 5: AGGREGATION (Spark SQL)
├─ Aggregates silver/orders/ by day, region, segment
├─ Computes revenue, order count, metrics
└─ Writes to MinIO (s3://gold/daily_revenue/)

STEP 6: SYNC TO OLAP (ClickHouse)
├─ Airflow job reads silver/orders/ and gold/daily_revenue/
├─ Inserts into ClickHouse.retail_analytics.orders_events
└─ Creates materialized views for common queries

STEP 7: QUERY (Trino/Spark SQL)
├─ Analyst writes: "SELECT revenue FROM gold.daily_revenue WHERE order_date = '2024-01-15'"
├─ Trino/Spark looks in Hive Metastore
├─ Finds data at s3://data-forge/gold/daily_revenue/
├─ Returns result instantly
└─ User gets: Revenue = $45,000

STEP 8: VISUALIZE (Superset)
├─ Dashboard connects to Trino
├─ Queries data
└─ User sees chart: Revenue trending up ↑
```

---

## 🧭 Understanding Profiles (Which Services to Start)

**Profile** = A group of related services you can start together.

```
docker compose --profile core up -d
  ├─ PostgreSQL        (source database)
  ├─ Kafka             (event broker)
  ├─ Debezium          (database spy)
  ├─ Schema Registry   (schema validator)
  ├─ MinIO             (data lake storage)
  ├─ ClickHouse        (analytics database)
  ├─ Hive Metastore    (table catalog)
  ├─ Redis             (caching)
  └─ Kafka UI          (web UI to see Kafka topics)

  Memory: ~6GB, Disk: ~10GB

docker compose --profile airflow up -d
  ├─ Airflow Webserver (UI at localhost:8085)
  ├─ Airflow Scheduler (runs DAGs)
  ├─ Airflow Worker    (executes tasks)
  ├─ Airflow Triggerer (handles timed events)
  └─ PostgreSQL        (Airflow metastore)

  Memory: ~2GB, Disk: ~5GB

docker compose --profile explore up -d
  ├─ JupyterLab        (notebooks at localhost:8888)
  ├─ Superset          (dashboards at localhost:8089)
  └─ Spark             (SQL/Batch processing)

  Memory: ~4GB, Disk: ~3GB

docker compose --profile datagen up -d
  ├─ Data Generator    (creates fake orders)
  └─ Kafka UI          (see topics)

  Memory: ~1GB, Disk: ~1GB
```

**Typical startup sequence**:

```
1. docker compose --profile core up -d
   (Wait 5 min for services to be healthy)
2. docker compose --profile datagen up -d
   (Now data is flowing)
3. docker compose --profile airflow up -d
   (Now you can schedule jobs)
4. docker compose --profile explore up -d
   (Now you can query and visualize)
```

---

## 🗂️ File Structure Explained

```
data-forge/
│
├─ infra/                        ← All services live here
│  ├─ postgres/                  ← PostgreSQL configs and init scripts
│  ├─ kafka/                     ← Kafka broker config
│  ├─ minio/                     ← Object storage
│  ├─ spark/                     ← Spark configuration
│  ├─ airflow/
│  │  ├─ dags/                   ← Workflow definitions (what to run)
│  │  └─ processing/
│  │     └─ spark/               ← Spark jobs called by Airflow
│  ├─ debezium/                  ← CDC connector config
│  ├─ clickhouse/                ← Analytics DB config
│  ├─ hive-metastore/            ← Metadata catalog
│  ├─ schema-registry/           ← Schema definitions
│  └─ data-generator/            ← Fake data generator
│
├─ notebooks/                    ← Interactive learning
│  ├─ examples/
│  │  └─ quick-connections.ipynb ← Test if services work
│  └─ lessons/
│     ├─ streaming/              ← Kafka + Spark lessons
│     └─ iceberg/                ← Apache Iceberg lessons
│
├─ docs/                         ← Documentation
│  ├─ LAYER-0-FOUNDATION.md      ← Docker & containerization
│  ├─ LAYER-1-STORAGE.md         ← Postgres, MinIO, ClickHouse
│  ├─ LAYER-2-STREAMING.md       ← Kafka, Debezium, Schema Registry
│  ├─ LAYER-3-CDC.md             ← Change data capture details
│  ├─ LAYER-4-SPARK.md           ← Apache Spark details
│  ├─ LAYER-5-METASTORE.md       ← Hive Metastore details
│  ├─ LAYER-6-QUERY-ENGINES.md   ← Trino, Spark SQL
│  ├─ LAYER-7-AIRFLOW.md         ← Airflow orchestration
│  ├─ LAYER-8-VISUALIZATION.md   ← Superset, JupyterLab
│  ├─ services.md                ← Index of all services
│  └─ learning-path.md           ← Recommended learning sequence
│
├─ docker-compose.yml            ← Main orchestration file (defines all services)
└─ README.md                     ← Quick start guide
```

---

## ⚡ Key Concepts Simplified

### Bronze-Silver-Gold Pattern

```
BRONZE LAYER: Raw
├─ Data as-is from sources
├─ Format: Parquet, CSV, JSON
├─ Quality: Low (may have duplicates, nulls, wrong types)
├─ Use: Testing, debugging, compliance (audit log)
└─ Location: s3://bronze/

SILVER LAYER: Clean
├─ Deduplicated, typed, validated
├─ Applied business logic (calculations, rules)
├─ Quality: High
├─ Use: Analytics, reports
└─ Location: s3://silver/

GOLD LAYER: Aggregated
├─ Pre-computed summaries, KPIs
├─ Quality: Production-ready
├─ Use: Dashboards, reports, APIs
└─ Location: s3://gold/

Example:
Order Event {order_id: 12345, cust_id: 999, total: 49.99, created_at: 1704067200}

BRONZE:
  Raw event, exactly as received
  s3://bronze/orders/2024/01/01/order_12345.json

SILVER:
  Deduplicated, validated, enriched with customer segment
  SELECT order_id, customer_segment, total, order_date
  FROM silver.orders
  WHERE order_id = 12345
  Result: {order_id: 12345, segment: "VIP", total: 49.99, order_date: 2024-01-01}

GOLD:
  Pre-aggregated daily revenue
  SELECT SUM(total) as daily_revenue FROM gold.daily_revenue
  WHERE order_date = '2024-01-01'
  Result: {daily_revenue: $145,230}
```

### Pub-Sub (Publish-Subscribe)

```
Without Pub-Sub:
App A → App B (direct link)
App A → App C (direct link)
Add App D? → Add two more direct links = chaos

With Pub-Sub (Kafka):
App A → Kafka Topic → {App B, App C, App D, ...} (all independent)
Add App E? → Kafka doesn't care, App E just subscribes
```

### Partition (Parallelism)

```
Single Partition:
Topic: Orders
[Event1] → [Event2] → [Event3] → [Event4] → [Event5]
One consumer reads sequentially: slow

Multiple Partitions:
Partition 0: [Event1] → [Event3] → [Event5]
Partition 1: [Event2] → [Event4]

Consumer Group reads all partitions in parallel: fast!
```

### Exactly-Once Processing

```
Without exactly-once:
Event arrives in Kafka → Spark reads it
  ├─ Spark succeeds, writes to MinIO, but crashes before committing offset
  └─ Next run: reads event again → duplicate!

With exactly-once (Spark's guarantee):
Event arrives in Kafka → Spark reads it
  ├─ Spark succeeds, writes to MinIO
  ├─ Spark commits offset
  ├─ Even if crashes after, offset is saved
  └─ Next run: doesn't re-read event

Magic: No duplicates!
```

---

## 🚀 Quick Start (Your First End-to-End Run)

### Step 1: Start Core Services

```bash
docker compose --profile core up -d
# Wait 3-5 minutes for everything to be healthy
docker compose ps
# Check: all should say "healthy" or "running"
```

### Step 2: Verify Connection (JupyterLab)

```bash
docker compose --profile explore up -d
# Open http://localhost:8888
# Run notebook: notebooks/examples/quick-connections.ipynb
# This tests all connections
```

### Step 3: Start Data Generation

```bash
docker compose --profile datagen up -d
# Check Kafka UI: http://localhost:8082
# Should see topics: orders, inventory, customers, shipments
```

### Step 4: Run a Spark Job

```bash
# In JupyterLab, open: notebooks/lessons/streaming/streaming-fundamentals-lesson.ipynb
# Follow along, execute cells
# Watch data flow from Kafka → MinIO
```

### Step 5: Query in Superset

```bash
docker compose --profile explore up -d
# Open http://localhost:8089 (admin/admin)
# Create a chart: SELECT * FROM ClickHouse.orders
# Visualize!
```

---

## 📝 Next Steps to Learn

1. **Run notebooks in sequence**:
   - `quick-connections.ipynb` ← Does everything work?
   - `streaming-fundamentals-lesson.ipynb` ← How does Kafka + Spark work?
   - `bronze-layer-iceberg-example.ipynb` ← How do we build data lakes?

2. **Explore services**:
   - Kafka UI: http://localhost:8082 (see events flow)
   - Airflow UI: http://localhost:8085 (schedule jobs)
   - Superset: http://localhost:8089 (make dashboards)
   - MinIO: http://localhost:9001 (browse data lake)

3. **Read docs in order**:
   - `LAYER-1-STORAGE.md` → Understand databases
   - `LAYER-2-STREAMING.md` → Understand Kafka
   - `LAYER-4-SPARK.md` → Learn transformations
   - `LAYER-7-AIRFLOW.md` → Learn orchestration

4. **Modify and experiment**:
   - Edit `infra/data-generator/main.py` to change data
   - Edit `infra/airflow/dags/` to create new workflows
   - Create new Superset dashboards

---

## 🎓 Recommended Reading Order

If you're new to data engineering:

1. This guide (you're reading it!)
2. [LAYER-0-FOUNDATION.md](docs/LAYER-0-FOUNDATION.md) — Understand Docker
3. [LAYER-1-STORAGE.md](docs/LAYER-1-STORAGE.md) — Databases explained
4. [LAYER-2-STREAMING.md](docs/LAYER-2-STREAMING.md) — Kafka explained
5. Run the notebooks
6. [LAYER-4-SPARK.md](docs/LAYER-4-SPARK.md) — Learn Spark
7. [LAYER-7-AIRFLOW.md](docs/LAYER-7-AIRFLOW.md) — Learn Airflow
8. Explore other layers as needed

---

## ❓ Common Questions

**Q: Why do we need all three databases (Postgres, MinIO, ClickHouse)?**
A: Different jobs:

- Postgres = Real-time transactions (checkout, profile update)
- MinIO = Bulk storage + historical archive
- ClickHouse = Fast analytics (dashboards, reports)

**Q: Why Kafka instead of just writing to MinIO?**
A: Kafka provides:

- Replay capability (rewind and re-read events)
- Decoupling (producers don't know about consumers)
- Real-time delivery (not waiting for batch windows)
- Partitioning (parallel processing)

**Q: What's the difference between Spark and Trino?**
A:

- Spark = Transform data (clean, join, aggregate), write results
- Trino = Query data (ask questions), return results instantly

**Q: Can I skip the "silver" layer and go bronze → gold?**
A: Technically yes, but silver is good practice because:

- Reusable cleaned data (don't repeat cleaning)
- Easier debugging (find where issue happened)
- Audit trail (track data lineage)

**Q: Why is it called "Bronze-Silver-Gold"?**
A: Inspired by Olympics:

- Bronze = Good but rough
- Silver = Better, refined
- Gold = Best, polish
  Data quality improves as you go up layers.

---

## 🏁 You Now Understand Data Forge!

You've learned:
✅ What each component does
✅ Why we need each component
✅ How data flows through the system
✅ How layers build on each other
✅ How to start services incrementally
✅ What each file in the project is for

**Next**: Start `docker compose --profile core up -d` and run a notebook!

Happy learning! 🚀
