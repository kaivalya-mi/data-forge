# Layer 4: Processing — Apache Spark & Distributed Computation

> **Your mission**: Understand Spark architecture, how it processes data, and why it's the backbone of modern data engineering.

---

## The Core Problem Spark Solves

### Without Spark (Single-Machine Processing)

```
Workstation laptop:
- 16 GB RAM
- Read: SELECT * FROM parquet file (100 GB)
- CRASH: Out of memory
- Result: Manual chunking, slow scripts, pain
```

### With Spark (Distributed Processing)

```
Spark cluster (3 machines):
- 3 × 16 GB = 48 GB total
- Read: 100 GB parquet file partitioned across 3 machines
- Each machine processes its 33 GB chunk in parallel
- Result: Fast, scalable, can handle petabytes
```

---

## What is Apache Spark?

### Conceptually

**Spark** = Compute engine that:

1. **Distributes** data across many machines
2. **Parallelizes** processing
3. **Abstracts** away cluster complexity (you write single-machine code)

### Use Cases

| Use Case                 | Before Spark                    | With Spark                                 |
| ------------------------ | ------------------------------- | ------------------------------------------ |
| Process 1 TB Parquet     | `pandas.read_parquet()` crashes | `spark.read.parquet()` reads in parallel   |
| Join 2 large tables      | OOM errors                      | Distributed join, automatic partitioning   |
| Real-time streaming      | ???                             | Spark Streaming ingests Kafka in real-time |
| Machine learning         | Scikit-learn on 1 machine       | MLlib on cluster                           |
| SQL queries on data lake | Write custom code               | `spark.sql()` like database                |

---

## Spark Architecture in Data Forge

### Cluster Layout

```
┌─────────────────────────────────────────────┐
│          Spark Master (Driver)              │
│  - Parses your Spark job                    │
│  - Creates execution plan                   │
│  - Coordinates executors                    │
│  - Tracks job progress                      │
└────────────┬────────────────────────────────┘
             │ (sends tasks)
     ┌───────┼────────┐
     ↓       ↓        ↓
┌─────────────────┐  ┌─────────────────┐  ┌─────────────────┐
│ Spark Executor 1│  │ Spark Executor 2│  │ Spark Executor 3│
│ - Runs tasks    │  │ - Runs tasks    │  │ - Runs tasks    │
│ - Stores data   │  │ - Stores data   │  │ - Stores data   │
│ (8 GB RAM)      │  │ (8 GB RAM)      │  │ (8 GB RAM)      │
└─────────────────┘  └─────────────────┘  └─────────────────┘
     ↓                ↓                    ↓
  Partition 0      Partition 1          Partition 2
  (Orders 0-1M)    (Orders 1M-2M)       (Orders 2M-3M)
```

In Data Forge, Spark runs in a **single container** (not a full cluster), but the principles are identical.

### Execution Modes

```yaml
# docker-compose.yml
spark:
  image: bitnami/spark:3.4.0
  environment:
    SPARK_MODE: master # Can be: master, worker
    SPARK_RPC_AUTHENTICATION_ENABLED: "no"
    SPARK_RPC_ENCRYPTION_ENABLED: "no"
    SPARK_SSL_ENABLED: "no"
    SPARK_USER: spark
  ports:
    - "8080:8080" # Spark UI
    - "7077:7077" # Spark cluster port
```

**Spark UI**: http://localhost:8080

- See active jobs, executors, memory usage
- Debug task failures

### Job Submission

Jobs are submitted to Spark Master:

```bash
# Submit a batch processing job
docker compose exec spark spark-submit \
  --master spark://spark:7077 \
  --deploy-mode client \
  --driver-memory 2g \
  --executor-memory 2g \
  --num-executors 2 \
  /opt/spark/jobs/process_orders.py

# Args explained:
# --master spark://spark:7077 → Spark cluster location
# --driver-memory 2g → Memory for driver (master)
# --executor-memory 2g → Memory per executor
# --num-executors 2 → Number of executor processes
# /opt/spark/jobs/process_orders.py → Script to run
```

---

## Spark Concepts: RDD, DataFrame, SQL

### Level 1: RDD (Resilient Distributed Dataset)

**RDD** = Low-level API, distributed collection of objects.

```python
# Create RDD
rdd = spark.sparkContext.textFile("s3a://bronze/orders.txt")

# Transform (lazy)
rdd2 = rdd.map(lambda line: line.split(","))      # Split each line
rdd3 = rdd2.filter(lambda fields: fields[2] > 100)  # Filter by amount

# Action (executed immediately)
result = rdd3.take(10)  # Get first 10 records
```

**Pro**: Maximum flexibility  
**Con**: Complex, slow, need to think about parallelization

### Level 2: DataFrame (Recommended)

**DataFrame** = Distributed table, like Pandas but for clusters.

```python
# Read Parquet into DataFrame
df = spark.read.parquet("s3a://bronze/orders/2026-04-29/")

# Show schema
df.printSchema()
# root
#  |-- order_id: long
#  |-- customer_id: long
#  |-- amount: double
#  |-- status: string

# Transform (lazy)
df2 = df.filter(col("amount") > 100)  # Filter
df3 = df2.select("order_id", "customer_id", "amount")  # Project

# Action
df3.show(10)  # Display results
df3.write.parquet("s3a://silver/orders/")  # Write to lake
```

**Pro**: Optimized, familiar syntax  
**Con**: Fixed schema

### Level 3: SQL

**SQL** = Query DataFrames using SQL syntax.

```python
# Register DataFrame as temp table
df.createOrReplaceTempView("orders")

# Query using SQL
result = spark.sql("""
    SELECT
        customer_id,
        COUNT(*) as order_count,
        SUM(amount) as total_spent
    FROM orders
    WHERE amount > 100
    GROUP BY customer_id
    ORDER BY total_spent DESC
""")

result.show()
```

**Pro**: Familiar to SQL users  
**Con**: Slightly less flexible

---

## Data Forge's Spark Jobs

### Location & Structure

```
infra/airflow/processing/spark/jobs/
├─ bronze_events_kafka_stream.py     # Kafka → MinIO bronze
├─ silver_retail_star_schema.py      # MinIO bronze → silver
├─ _spark_common.py                  # Shared utilities
└─ infra/airflow/spark-defaults.conf # Spark config
```

### Example Job: bronze_events_kafka_stream.py

```python
# Purpose: Stream Kafka topics → MinIO bronze

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, current_timestamp
import json

# Initialize Spark session
spark = SparkSession \
    .builder \
    .appName("KafkaToBronze") \
    .getOrCreate()

# Read Kafka streams
kafka_df = spark \
    .readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "kafka:9092") \
    .option("subscribe", "orders,inventory,customers") \
    .option("startingOffsets", "earliest") \
    .load()

# Kafka message is binary, parse to JSON
schema = "... (Avro schema)"
parsed_df = kafka_df.select(
    from_json(col("value").cast("string"), schema).alias("data"),
    col("timestamp")
)

# Extract fields
flattened_df = parsed_df.select(
    col("data.order_id"),
    col("data.customer_id"),
    col("data.amount"),
    col("timestamp")
)

# Write to MinIO bronze with checkpointing
query = flattened_df \
    .writeStream \
    .format("parquet") \
    .option("path", "s3a://bronze/kafka/orders/") \
    .option("checkpointLocation", "s3a://bronze/_checkpoint/kafka_orders") \
    .partitionBy("year", "month", "day") \
    .mode("append") \
    .start()

# Await termination (keeps running)
query.awaitTermination()
```

### Example Job: silver_retail_star_schema.py

```python
# Purpose: Read bronze → denormalize → write silver

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, sum, count, when

spark = SparkSession.builder.appName("BronzeToSilver").getOrCreate()

# Read bronze layer (already deduplicated in Kafka layer)
orders_df = spark.read.parquet("s3a://bronze/kafka/orders/")
customers_df = spark.read.parquet("s3a://bronze/kafka/customers/")
inventory_df = spark.read.parquet("s3a://bronze/kafka/inventory/")

# Join into star schema
# Fact table: orders with customer and inventory dimensions
star_schema = orders_df \
    .join(customers_df, "customer_id") \
    .join(inventory_df, "sku") \
    .select(
        col("order_id"),
        col("orders.customer_id"),
        col("customers.name"),
        col("customers.segment"),
        col("inventory.sku"),
        col("inventory.warehouse"),
        col("orders.amount"),
        col("orders.timestamp")
    )

# Write silver layer
star_schema.write \
    .mode("overwrite") \
    .parquet("s3a://silver/retail_star_schema/")

# Also write summary table (fact aggregation)
daily_summary = orders_df \
    .groupBy(to_date("timestamp").alias("date")) \
    .agg(
        count("*").alias("order_count"),
        sum("amount").alias("total_revenue")
    )

daily_summary.write \
    .mode("append") \
    .parquet("s3a://silver/daily_revenue/")
```

---

## Spark Config in Data Forge

### spark-defaults.conf

```properties
# infra/airflow/spark-defaults.conf

# Memory allocation
spark.driver.memory                 2g
spark.executor.memory               2g
spark.executor.cores                2

# S3 / MinIO configuration
spark.hadoop.fs.s3a.endpoint        http://minio:9000
spark.hadoop.fs.s3a.access.key      minio
spark.hadoop.fs.s3a.secret.key      minio123
spark.hadoop.fs.s3a.path.style.access true
spark.hadoop.fs.s3a.impl            org.apache.hadoop.fs.s3a.S3AFileSystem

# Kafka configuration
spark.kafka.bootstrap.servers       kafka:9092

# Hive / Metastore
spark.sql.warehouse.dir             s3a://warehouse/
spark.sql.catalog.spark_catalog     org.apache.spark.sql.delta.catalog.DeltaCatalog
spark.sql.extensions                io.delta.sql.DeltaSparkSessionExtension
```

### Environment Variables (in Airflow)

```yaml
# docker-compose.yml airflow-common
environment:
  SPARK_HOME: /opt/spark
  SPARK_JARS_DIR: /opt/spark/jars
  AWS_JAVA_V1_DISABLE_DEPRECATION_ANNOUNCEMENT: "true"
  S3_ENDPOINT: minio:9000
  S3_ACCESS_KEY: minio
  S3_SECRET_KEY: minio123
```

---

## Key Spark Concepts for Data Forge

### Transformations (Lazy)

```python
df.filter(...)          # Doesn't execute yet
df.select(...)          # Still lazy
df.join(...)            # Still lazy
df.groupBy(...).agg(...) # Still lazy
```

**Benefit**: Spark can optimize full pipeline

### Actions (Eager)

```python
df.show()               # EXECUTES
df.collect()            # EXECUTES
df.write.parquet(...)   # EXECUTES
df.count()              # EXECUTES
```

**Effect**: Immediately triggers computation

### Partitioning

```python
# Write with partitions (performance optimization)
df.write \
    .partitionBy("year", "month", "day") \
    .parquet("s3a://bronze/orders/")

# Result: s3a://bronze/orders/year=2026/month=04/day=29/...

# Read only specific partition (faster)
spark.read.parquet("s3a://bronze/orders/year=2026/month=04/")
```

### Shuffle (Data Redistribution)

```python
# Spark must move data between executors (expensive!)
df.groupBy("customer_id").agg(...)  # Shuffle: groups customers together
df.join(other_df, "key")            # Shuffle: aligns keys
df.repartition(100)                 # Shuffle: redistribute data

# Minimizing shuffles = faster jobs
```

---

## Interactive Spark with Spark Shell

Debug or explore data in real-time:

```bash
# Start Spark shell (PySpark interactive)
docker compose exec spark pyspark \
    --master spark://spark:7077 \
    --conf spark.hadoop.fs.s3a.endpoint=http://minio:9000 \
    --conf spark.hadoop.fs.s3a.access.key=minio \
    --conf spark.hadoop.fs.s3a.secret.key=minio123

# Now in Python REPL:
>>> df = spark.read.parquet("s3a://bronze/orders/")
>>> df.show()
>>> df.count()
>>> df.filter(col("amount") > 100).show()
```

---

## Spark Streaming: Real-Time Processing

### Micro-Batch Model

Spark Streaming processes data in tiny batches (not event-by-event):

```python
df = spark.readStream.format("kafka").load()

# Every X seconds, Spark:
# 1. Fetches new messages from Kafka
# 2. Processes batch (same as batch processing)
# 3. Writes results
# 4. Saves checkpoint (resume point if crash)
# 5. Loop back to step 1

df.writeStream \
    .format("parquet") \
    .option("checkpointLocation", "s3a://bronze/_checkpoint/") \
    .option("path", "s3a://bronze/kafka/orders/") \
    .start()
```

**Latency**: 1-10 seconds (depends on batch interval)  
**Throughput**: Can handle millions of events/second  
**Exactly-once**: Checkpoints ensure no data loss or duplication

---

## Troubleshooting Spark Jobs

### Out of Memory (OOM)

```
java.lang.OutOfMemoryError: Java heap space

Fix: Increase executor memory
docker compose exec spark spark-submit \
  --executor-memory 4g \  # Increase from 2g
  job.py
```

### Slow Job / Task Timeout

```
Check Spark UI (http://localhost:8080)
- Look at task duration
- Find slow executors
- Check shuffle metrics (large shuffles = slow)

Fix options:
1. Increase partitions before join/group
2. Add more executors
3. Optimize data format (Parquet > CSV)
```

### S3 Connection Error

```
java.io.FileNotFoundException: s3a://bronze/...

Fix: Check endpoint configuration
spark-submit --conf spark.hadoop.fs.s3a.endpoint=http://minio:9000 ...
```

### Kafka Offset Out of Range

```
The offsets for partition 0 were cleared

Fix: Set startingOffsets properly
.option("startingOffsets", "earliest")  # or "latest"
```

---

## Quick Reference

| Term               | Meaning                                 |
| ------------------ | --------------------------------------- |
| **RDD**            | Low-level distributed collection        |
| **DataFrame**      | Distributed table (recommended)         |
| **Transformation** | Lazy operation (filter, map, join)      |
| **Action**         | Eager operation (show, write, count)    |
| **Shuffle**        | Data redistribution (slow, minimize it) |
| **Partition**      | Chunk of data on one executor           |
| **Stage**          | Group of tasks between shuffles         |
| **Streaming**      | Continuous processing of event streams  |
| **Checkpoint**     | Saved state for recovery                |

---

## Next Steps

✅ Understand: Spark distributes computation across executors  
✅ Understand: DataFrames are the main API  
✅ Understand: Transformations are lazy, actions are eager  
✅ Understand: Streaming processes Kafka as micro-batches

**When ready**, move to → **Layer 5: Metadata Catalog (Hive Metastore)**

This is where table definitions live so all tools can find them.
