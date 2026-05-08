# Layer 8: Visualization & Exploration — BI & Interactive Analysis

> **Your mission**: Understand how analysts and stakeholders consume data through dashboards and notebooks.

---

## Two Personas, Two Tools

### Data Analyst (Technical)

```
→ Needs: SQL queries, Python scripts, flexibility
→ Tool: JupyterLab (interactive notebook)
→ Workflow: Query → Visualize → Share
```

### Business Stakeholder (Non-Technical)

```
→ Needs: Point-and-click dashboard, KPIs, no SQL
→ Tool: Superset (BI Platform)
→ Workflow: Pre-built dashboard → Monitor metrics → Take action
```

---

## Apache Superset: Self-Service BI Platform

### What It Is

**Superset** = Modern, open-source business intelligence platform that:

1. **Connects** to multiple data sources
2. **Visualizes** data without coding
3. **Shares** dashboards via web UI
4. **Enables** drill-down and filtering

### Architecture

```
┌─────────────────────────────────────────────┐
│       Superset Web Server                   │
│  http://localhost:8089                      │
│                                             │
│  ┌──────────────────────────────────────┐  │
│  │ Dashboard Builder (drag-and-drop)    │  │
│  └──────────────────────────────────────┘  │
│  ┌──────────────────────────────────────┐  │
│  │ Chart/Visualization Authoring        │  │
│  └──────────────────────────────────────┘  │
│  ┌──────────────────────────────────────┐  │
│  │ SQL Query Editor                      │  │
│  └──────────────────────────────────────┘  │
└─────────────┬──────────────────────────────┘
              │
    ┌─────────┼──────────┐
    ↓         ↓          ↓
  Hive     ClickHouse  Postgres
(S3/MinIO) (Analytics) (Source)
```

### In Data Forge

```yaml
superset:
  build:
    context: ./infra/superset
  environment:
    SUPERSET_ADMIN_USERNAME: admin
    SUPERSET_ADMIN_PASSWORD: admin
    DATABASE_SQLALCHEMY_URI: postgresql://superset:superset@postgres/superset
  ports:
    - "8089:8088"
  volumes:
    - ./infra/superset/provisioning/databases.yaml:/app/provisioning/databases.yaml
```

### Superset Setup: Connecting Data Sources

**Superset → Settings → Database Connections**

```
1. Add Hive Connection
   - Host: hive-metastore
   - Port: 9083
   - Engine: Trino (connects to Hive Metastore)

2. Add ClickHouse Connection
   - Host: clickhouse
   - Port: 8123
   - Database: default

3. Add PostgreSQL Connection
   - Host: postgres
   - Port: 5432
   - Database: retail
```

### Creating a Chart (Visualization)

**Step 1: Choose Data Source**

```
Select: ClickHouse → default → orders
```

**Step 2: Choose Visualization Type**

```
Options: Table, Bar, Pie, Line, Scatter, Map, etc.
Select: Time Series Chart
```

**Step 3: Configure Visualization**

```
Time Column: timestamp
Metric: COUNT(*)
Groupby: YEAR(timestamp), MONTH(timestamp)
Filter: WHERE status = 'COMPLETED'
```

**Step 4: View Chart**

```
Output: Line chart showing orders over time
```

### Creating a Dashboard

```
1. Create new dashboard: "Retail KPIs"
2. Add charts from library:
   - Daily Revenue (line chart)
   - Orders by Status (pie chart)
   - Top 10 Customers (bar chart)
   - Inventory Health (gauge)
3. Add filters (Date Range, Region, etc.)
4. Arrange layout (drag-drop)
5. Set refresh rate (real-time, 5 min, 1 hour)
6. Share with stakeholders
```

### Dashboard Features

```
┌────────────────────────────────────────┐
│ Filter Panel (Date, Region, Status)    │
├────────────────────────────────────────┤
│  [Revenue KPI]    [Order Count]        │
│  $1.2M            5,432                │
├────────────────────────────────────────┤
│         [Revenue Trend]                │
│   (line chart)                         │
├────────────────────────────────────────┤
│ [Top 10 Customers]  [Inventory Health]│
│ (table)             (gauge)           │
└────────────────────────────────────────┘
```

---

## Common Superset Use Cases

### Use Case 1: Executive Dashboard

**For**: C-level stakeholders
**Refresh**: Real-time (ClickHouse)
**Metrics**: Revenue, Margin, Customer Count, LTV

```sql
-- Query: Daily revenue with trend
SELECT
    DATE_TRUNC('day', timestamp) as day,
    SUM(amount) as revenue,
    COUNT(DISTINCT customer_id) as unique_customers,
    SUM(amount) / COUNT(DISTINCT customer_id) as avg_order_value
FROM ClickHouse.default.orders
WHERE timestamp >= DATE_SUB(NOW(), INTERVAL 90 DAY)
GROUP BY day
ORDER BY day DESC;
```

### Use Case 2: Operations Dashboard

**For**: Team leads
**Refresh**: Hourly
**Metrics**: Pipeline status, error rates, data freshness

```sql
-- Query: Data freshness check
SELECT
    table_name,
    MAX(load_timestamp) as last_load,
    COUNT(*) as row_count
FROM system.query_log
GROUP BY table_name
ORDER BY last_load DESC;
```

### Use Case 3: Customer Analytics

**For**: Marketing team
**Refresh**: Daily
**Metrics**: Cohorts, retention, LTV

```sql
-- Query: Customer segments with metrics
SELECT
    customer_segment,
    COUNT(DISTINCT customer_id) as customers,
    SUM(amount) as total_spent,
    AVG(order_count) as avg_orders,
    PERCENTILE(amount, 0.95) as percentile_95
FROM Hive.default.customer_360
GROUP BY customer_segment;
```

---

## JupyterLab: Interactive Notebooks for Analysts

### What It Is

**JupyterLab** = Web-based IDE for data science:

- **Interactive Python/SQL** cells
- **Real-time visualization**
- **Markdown documentation**
- **Share notebooks** as `.ipynb` files

### In Data Forge

```yaml
jupyterlab:
  build:
    context: ./infra/jupyterlab
  environment:
    JUPYTER_ENABLE_LAB: "yes"
  ports:
    - "8888:8888"
  volumes:
    - ./notebooks:/home/jovyan/work
```

Access: http://localhost:8888 (password: `password`)

### Notebook Workflow

**Cell 1: Import & Connect**

```python
from pyspark.sql import SparkSession
import pandas as pd
import matplotlib.pyplot as plt

# Create Spark session
spark = SparkSession.builder \
    .appName("Analysis") \
    .enableHiveSupport() \
    .getOrCreate()
```

**Cell 2: Load Data**

```python
# Read from Hive
df = spark.sql("SELECT * FROM default.orders_deduped LIMIT 100000")

# Convert to Pandas for analysis
pdf = df.toPandas()
pdf.shape  # (100000, 5) → 100k rows, 5 columns
```

**Cell 3: Explore**

```python
# Quick stats
pdf.describe()

# Check data types
pdf.dtypes

# Find nulls
pdf.isnull().sum()
```

**Cell 4: Analyze**

```python
# Group by customer segment
segment_analysis = pdf.groupby('status').agg({
    'amount': ['sum', 'mean', 'count'],
    'customer_id': 'nunique'
})

segment_analysis
```

**Cell 5: Visualize**

```python
# Plot
segment_analysis['amount']['sum'].plot(kind='bar', figsize=(10, 6))
plt.title('Revenue by Order Status')
plt.xlabel('Status')
plt.ylabel('Revenue ($)')
plt.show()
```

**Cell 6: Export Results**

```python
# Save as CSV for reporting
segment_analysis.to_csv('/home/jovyan/work/segment_analysis.csv')

# Or write back to lake
pdf.to_parquet('s3a://gold/segment_analysis/')
```

### Pre-Installed Connections

JupyterLab has pre-configured access to:

```python
# Spark (distributed computing)
spark.read.parquet("s3a://silver/...")

# ClickHouse (analytics DB)
import clickhouse_driver
client = clickhouse_driver.Client('clickhouse')
client.execute("SELECT * FROM orders LIMIT 10")

# PostgreSQL (source DB)
import psycopg2
conn = psycopg2.connect(
    host='postgres',
    database='retail',
    user='postgres',
    password='password'
)

# MinIO (S3 compatible)
import boto3
s3 = boto3.client(
    's3',
    endpoint_url='http://minio:9000',
    aws_access_key_id='minio',
    aws_secret_access_key='minio123'
)
```

---

## Comparison: Superset vs JupyterLab

| Aspect             | Superset                          | JupyterLab                        |
| ------------------ | --------------------------------- | --------------------------------- |
| **Audience**       | Business users                    | Data analysts                     |
| **UI**             | Point-and-click dashboard builder | Code-based notebook               |
| **Learning Curve** | Low (no coding)                   | Medium (SQL + Python)             |
| **Flexibility**    | Medium (pre-built visualizations) | High (any Python library)         |
| **Refresh**        | Manual or scheduled               | Manual (when you run)             |
| **Sharing**        | Dashboard URLs                    | `.ipynb` files + links            |
| **Collaboration**  | View-only sharing                 | Edit shared notebooks             |
| **Performance**    | Fast (read-only queries)          | Variable (depends on computation) |
| **Use Case**       | KPI monitoring                    | Exploration & discovery           |

**In Practice**: Use BOTH

- Superset for executives (monitoring)
- JupyterLab for analysts (discovery)

---

## Advanced: Combining Tools

### Example: Analyst Discovers Insight → Dashboard It

**Step 1: Jupyter Discovery**

```python
# Analyst explores customer data in JupyterLab
df = spark.sql("SELECT * FROM customer_360")
insights = df.groupby('segment').agg(...)
# Discovers: Segment A has highest LTV
```

**Step 2: Share Findings**

```
Slack: "Created new insight in notebooks/segment_analysis.ipynb"
```

**Step 3: Superset Dashboard**

```
Dashboard Creator:
1. Opens JupyterLab analysis
2. Creates SQL query in Superset:
   SELECT * FROM customer_360 WHERE segment = 'A'
3. Builds dashboard: "High-Value Customers"
4. Shares with executives
```

**Step 4: Executive Monitoring**

```
Executive:
- Views Superset dashboard daily
- Sees KPIs in real-time
- Doesn't need to understand how it works
```

---

## Notebook Examples in Data Forge

```
notebooks/
├─ examples/
│  └─ quick-connections.ipynb
│     (Pre-configured connections to all services)
├─ lessons/
│  ├─ streaming/
│  │  └─ Kafka consumption notebooks
│  └─ iceberg/
│     └─ Time-travel & table evolution notebooks
```

### Running a Notebook

1. Access JupyterLab: http://localhost:8888
2. Navigate to `notebooks/examples/quick-connections.ipynb`
3. Run cells to verify all connections
4. Create new notebook for your analysis

---

## Building Your First Dashboard

### Quick Start

1. **Start Superset profile**

   ```bash
   docker compose --profile explore up -d
   ```

2. **Access Superset**

   ```
   http://localhost:8089
   Login: admin / admin
   ```

3. **Add ClickHouse Connection**

   ```
   Settings → Database → + Database
   Engine: ClickHouse
   Host: clickhouse:8123
   Database: default
   ```

4. **Create Dataset**

   ```
   Datasets → + Create → Select "default.orders"
   ```

5. **Create Chart**

   ```
   Charts → + Create
   Dataset: orders
   Visualization: Time Series
   Metrics: COUNT(*)
   ```

6. **Create Dashboard**
   ```
   Dashboards → + Create → "My First Dashboard"
   + Add Chart → Select your chart
   ```

---

## Troubleshooting

### Superset Connection Failed

```bash
# Check ClickHouse is running
docker compose ps clickhouse

# Test connection from Superset container
docker compose exec superset \
    clickhouse-client -h clickhouse -d default

# Check network connectivity
docker compose exec superset ping clickhouse
```

### JupyterLab Slow Queries

```python
# Increase Spark memory
spark.stop()
spark = SparkSession.builder \
    .appName("Analysis") \
    .config("spark.driver.memory", "4g") \
    .config("spark.executor.memory", "4g") \
    .getOrCreate()

# Use limit() before toPandas()
df = spark.sql("SELECT * FROM large_table LIMIT 10000")
pdf = df.toPandas()  # Much faster
```

### Dashboard Not Refreshing

```
Dashboard Settings:
- Check "Refresh Interval"
- Set to "5 seconds" or "1 minute"
- Note: Refreshing too often impacts performance
```

---

## Quick Reference

| Component      | Purpose                                     |
| -------------- | ------------------------------------------- |
| **Superset**   | BI dashboards for business users            |
| **JupyterLab** | Interactive notebooks for analysts          |
| **Dashboard**  | Shared view of KPIs + charts                |
| **Chart**      | Single visualization (bar, line, pie, etc.) |
| **Dataset**    | Virtual table in Superset (SQL or table)    |
| **Notebook**   | Code + markdown + outputs (shareable)       |
| **Cell**       | Individual code block in notebook           |

---

## Next Steps (Optional Advanced)

✅ Understand: Superset for business dashboards  
✅ Understand: JupyterLab for analytical discovery  
✅ Understand: How analysts and execs consume data

**Optional next**: Data Generator layer (how synthetic data is created)

---

## You've Completed All Layers!

```
LAYER 0: Foundation (Docker, Compose, Networks) ✅
LAYER 1: Storage (PostgreSQL, MinIO, ClickHouse) ✅
LAYER 2: Streaming (Kafka, Schema Registry) ✅
LAYER 3: Data Capture (Debezium CDC) ✅
LAYER 4: Processing (Spark, Distributed Computation) ✅
LAYER 5: Metadata (Hive Metastore, Table Catalog) ✅
LAYER 6: Query Engines (Trino, ClickHouse SQL) ✅
LAYER 7: Orchestration (Airflow DAGs) ✅
LAYER 8: Visualization (Superset, JupyterLab) ✅
```

**You now understand the complete data stack from ingest to insights!**
