# Layer 7: Orchestration — Apache Airflow for DAG Management

> **Your mission**: Understand how to schedule, monitor, and orchestrate data pipelines as Directed Acyclic Graphs (DAGs).

---

## The Core Problem Airflow Solves

### Without Orchestration (Cron Hell)

```
Crontab:
0 2 * * * python /scripts/extract.py  # Extract at 2 AM
0 3 * * * python /scripts/transform.py # Transform at 3 AM (hope extract finished)
0 4 * * * python /scripts/load.py     # Load at 4 AM (hope transform finished)

Problems:
- If extract fails, transform still runs → garbage data
- No visibility: Did it succeed? How long did it take?
- Manual intervention to fix: SSH, restart script, cross fingers
- No history: Why did yesterday fail?
```

### With Airflow (DAG Orchestration)

```
DAG (Directed Acyclic Graph):
         extract_task
            ↓ (waits)
        transform_task
            ↓ (waits)
          load_task

Airflow:
- Enforces dependencies (transform only runs if extract succeeds)
- Monitors each task (success/failure/timeout)
- Retries on failure with exponential backoff
- Historical run data (logs, timing, status)
- Web UI for visibility and manual interventions
- Alerts (Slack, email) on failures
```

---

## What is Apache Airflow?

### Conceptually

**Airflow** = Workflow orchestration platform that:

1. **Defines** pipelines as code (DAGs)
2. **Schedules** execution based on triggers
3. **Executes** tasks reliably with retry logic
4. **Monitors** success/failure/timing
5. **Provides** Web UI for management

### Architecture

```
┌─────────────────────────────────────────────────────┐
│        Airflow Webserver                            │
│  http://localhost:8085                              │
│  - DAG management UI                                │
│  - Task monitoring                                  │
│  - Manual trigger capability                        │
└────────────────┬────────────────────────────────────┘
                 │
        ┌────────┼──────────┐
        ↓        ↓          ↓
    ┌──────────────────┐ ┌─────────────────┐
    │ Scheduler        │ │ Executor(s)     │
    │ - Parses DAGs    │ │ - Worker 1      │
    │ - Checks triggers│ │ - Worker 2      │
    │ - Queues tasks   │ │ - Worker N      │
    └──────────────────┘ └─────────────────┘
        ↓
    ┌──────────────────┐
    │ Metadata DB      │
    │ (Postgres)       │
    │ - DAG definitions│
    │ - Run history    │
    │ - Task status    │
    └──────────────────┘
```

### In Data Forge

```yaml
# docker-compose.yml
services:
  airflow-scheduler:
    image: apache/airflow:2.7.0-python3.11
    command: scheduler
    environment:
      AIRFLOW__CORE__EXECUTOR: CeleryExecutor
      AIRFLOW__DATABASE__SQL_ALCHEMY_CONN: postgresql://airflow:airflow@postgres/airflow
    volumes:
      - ./infra/airflow/dags:/opt/airflow/dags
      - ./infra/airflow/logs:/opt/airflow/logs

  airflow-webserver:
    image: apache/airflow:2.7.0-python3.11
    command: webserver
    ports:
      - "8085:8080"
    depends_on:
      - airflow-scheduler
```

---

## DAGs: Directed Acyclic Graphs

### What is a DAG?

**DAG** = A graph where:

- **Directed**: Edges have direction (task → task)
- **Acyclic**: No cycles (no infinite loops)
- **Graph**: Nodes (tasks) connected by edges (dependencies)

### Example DAG

```
         [Extract]
            ↓ (depends_on)
      [Transform Kafka]
      /      |      \
     ↓       ↓       ↓
  [Dedupe] [Join] [Agg]  (parallel)
     ↓       ↓       ↓
      [Write Bronze] (waits for all above)
         ↓ (depends_on)
      [Write Silver]
         ↓ (depends_on)
   [Load ClickHouse]
         ↓ (depends_on)
    [Notify Dashboard]
```

**Benefits**:

- Tasks run in parallel when possible (faster)
- Tasks skip if dependencies fail (no garbage)
- Clear visualization of pipeline

---

## Writing DAGs in Data Forge

### Basic DAG Structure

```python
# infra/airflow/dags/my_pipeline.py
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator

# Default arguments (apply to all tasks)
default_args = {
    'owner': 'data-engineering',
    'retries': 3,
    'retry_delay': timedelta(minutes=5),
    'start_date': datetime(2026, 1, 1),
    'email_on_failure': True,
    'email': ['alerts@company.com']
}

# Define DAG
dag = DAG(
    'retail_data_pipeline',
    default_args=default_args,
    description='Daily retail data refresh',
    schedule_interval='0 2 * * *',  # Every day at 2 AM
    catchup=False,                  # Don't backfill past runs
    tags=['retail', 'daily']
)

# Define tasks
extract_task = BashOperator(
    task_id='extract_from_postgres',
    bash_command='python /opt/airflow/scripts/extract.py',
    dag=dag
)

transform_task = SparkSubmitOperator(
    task_id='transform_kafka',
    application='/opt/spark/jobs/bronze_stream.py',
    conf={'spark.executor.memory': '2g'},
    dag=dag
)

load_task = BashOperator(
    task_id='load_clickhouse',
    bash_command='clickhouse-client < /scripts/load.sql',
    dag=dag
)

# Define dependencies
extract_task >> transform_task >> load_task
# Meaning: extract THEN transform THEN load
```

### Schedule Interval

```python
dag = DAG(
    'my_dag',
    schedule_interval='0 2 * * *',  # Cron format
    # Alternatives:
    # schedule_interval='@daily'     # Every day
    # schedule_interval='@hourly'    # Every hour
    # schedule_interval='0 */4 * * *' # Every 4 hours
    # schedule_interval=None         # Manual trigger only
)
```

---

## DAG Run Lifecycle

### 1. Scheduling

Airflow scheduler checks: "Should this DAG run now?"

```
DAG: schedule_interval = '0 2 * * *' (2 AM daily)
Time: 2026-04-29 02:00:00 UTC
Scheduler: "Yes, trigger run for 2026-04-28 (execution_date)"
```

Note: **execution_date** = Start of period (not end)

- If DAG runs at 2 AM, execution_date = 2026-04-28
- This gives batch data covering 2026-04-28

### 2. Task Queuing

Scheduler creates task instances:

```
DAG Run: 2026-04-28
├─ Task: extract_from_postgres [QUEUED]
├─ Task: transform_kafka [QUEUED]
└─ Task: load_clickhouse [QUEUED]
```

### 3. Task Execution

Executor picks up task, executes:

```
[SCHEDULED] → [QUEUED] → [RUNNING] → [SUCCESS]
                                 or → [FAILED]
```

If task fails:

```
[FAILED] → (wait 5 min) → [SCHEDULED] → [QUEUED] → [RUNNING]
(retry 1/3)
```

### 4. DAG Run Completion

Once all tasks complete:

```
DAG Run: 2026-04-28
├─ extract_from_postgres [SUCCESS] (2 min)
├─ transform_kafka [SUCCESS] (15 min)
├─ load_clickhouse [SUCCESS] (3 min)
├─ notify_dashboard [SUCCESS]
└─ DAG Status: [SUCCESS]
```

---

## Sensor Tasks: Waiting for External Events

Sometimes you need to wait for something external:

```python
from airflow.sensors.filesystem import FileSensor
from airflow.sensors.external_task import ExternalTaskSensor
from airflow.providers.apache.spark.sensors.spark_sql import SparkSqlSensor

# Wait for file
wait_for_input = FileSensor(
    task_id='wait_for_input_file',
    filepath='s3://input/data-2026-04-29.csv',
    timeout=3600,  # timeout after 1 hour
    poke_interval=60,  # check every 60 seconds
)

# Wait for external DAG to complete
wait_for_other_dag = ExternalTaskSensor(
    task_id='wait_for_upstream_pipeline',
    external_dag_id='upstream_pipeline',
    external_task_id='final_task',
    execution_date_fn=lambda dt: dt,  # Same execution date
)

# Wait for SQL condition
wait_for_data = SparkSqlSensor(
    task_id='wait_for_kafka_data',
    sql="SELECT COUNT(*) FROM orders WHERE date='{{ ds }}'",
    expected=True,  # Expecting non-zero count
)

# Create task sequence
wait_for_input >> wait_for_data >> transform_task
```

---

## DAGs in Data Forge

### Existing DAGs

```
infra/airflow/dags/
├─ bronze_events_kafka_stream_dag.py
│  └─ Task sequence: Kafka → MinIO bronze
└─ silver_retail_star_schema_dag.py
   └─ Task sequence: MinIO bronze → MinIO silver
```

### Example: bronze_events_kafka_stream_dag.py

```python
from airflow import DAG
from datetime import datetime, timedelta
from airflow.operators.bash import BashOperator

default_args = {
    'owner': 'data-engineering',
    'start_date': datetime(2026, 1, 1),
    'retries': 3,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    'bronze_events_kafka_stream',
    default_args=default_args,
    description='Stream Kafka → MinIO Bronze',
    schedule_interval='@hourly',  # Every hour
    catchup=False,
) as dag:

    spark_job = BashOperator(
        task_id='run_kafka_bronze_job',
        bash_command="""
            spark-submit \
            --master spark://spark:7077 \
            --deploy-mode client \
            --driver-memory 2g \
            --executor-memory 2g \
            /opt/spark/jobs/bronze_events_kafka_stream.py \
            --start-offset {{ ds }} \
            --end-offset {{ ds }}
        """
    )

    spark_job
```

### Example: silver_retail_star_schema_dag.py

```python
with DAG(
    'silver_retail_star_schema',
    default_args=default_args,
    description='Bronze → Silver (star schema)',
    schedule_interval='0 4 * * *',  # 4 AM daily (after bronze loads)
    catchup=False,
) as dag:

    transform_orders = SparkSubmitOperator(
        task_id='transform_orders',
        application='/opt/spark/jobs/transform_orders.py',
    )

    transform_customers = SparkSubmitOperator(
        task_id='transform_customers',
        application='/opt/spark/jobs/transform_customers.py',
    )

    join_tables = SparkSubmitOperator(
        task_id='join_to_star_schema',
        application='/opt/spark/jobs/join_star_schema.py',
    )

    load_clickhouse = BashOperator(
        task_id='load_to_clickhouse',
        bash_command='python /scripts/load_clickhouse.py',
    )

    # Dependencies: parallel execution, then join, then load
    [transform_orders, transform_customers] >> join_tables >> load_clickhouse
```

---

## Airflow Web UI

Access: http://localhost:8085

- Default: airflow / airflow

### DAG View

- List all DAGs
- Toggle on/off to prevent auto-scheduling
- Trigger manual run
- View task details

### Graph View

- Visual DAG dependency graph
- See which tasks succeeded/failed
- Drill into task logs

### Tree View

- Historical runs
- Status per run
- Quick spot of patterns (e.g., always fails on Mondays)

### Gantt View

- Timeline of task execution
- Identify bottlenecks
- See parallelization

---

## Monitoring & Alerts

### Task Failure Handling

```python
default_args = {
    'retries': 3,
    'retry_delay': timedelta(minutes=5),
    'on_failure_callback': notify_slack,  # Custom callback
}

def notify_slack(context):
    """Send alert to Slack on failure"""
    dag_id = context['dag'].dag_id
    task_id = context['task'].task_id
    message = f"Task {task_id} in {dag_id} FAILED"
    # Send to Slack webhook
```

### SLAs (Service Level Agreements)

```python
dag = DAG(
    'critical_pipeline',
    default_args={
        'sla': timedelta(hours=2),  # Task must complete in 2 hours
    },
)

# If task takes > 2 hours, Airflow marks as SLA miss
# Can trigger alerts
```

### Task Group for Organization

```python
from airflow.utils.task_group import TaskGroup

with DAG('organized_pipeline') as dag:

    with TaskGroup('bronze_layer'):
        kafka_to_bronze = SparkSubmitOperator(...)
        validate_bronze = PythonOperator(...)
        kafka_to_bronze >> validate_bronze

    with TaskGroup('silver_layer'):
        bronze_to_silver = SparkSubmitOperator(...)
        validate_silver = PythonOperator(...)
        bronze_to_silver >> validate_silver

    # Group dependencies
    TaskGroup('bronze_layer') >> TaskGroup('silver_layer')
```

---

## Troubleshooting Airflow

### DAG Not Appearing

```bash
# Check DAG parsing errors
docker compose exec airflow-scheduler \
    airflow dags list --verbose

# Check logs
docker compose logs airflow-scheduler | grep ERROR

# Validate DAG syntax
docker compose exec airflow-scheduler \
    python -c "from dags.my_dag import dag; print(dag)"
```

### Task Stuck in QUEUED

```bash
# Check if workers are available
docker compose exec airflow-scheduler \
    airflow celery inspect active

# Check Celery broker (Redis)
docker compose logs redis
```

### Task Timeout

```bash
# Increase task timeout
default_args = {
    'execution_timeout': timedelta(hours=1),
}

# Or set at task level
task = BashOperator(
    ...,
    execution_timeout=timedelta(hours=2),
)
```

### Logs Not Appearing

```bash
# Check log volume is mounted
docker compose exec airflow-scheduler \
    ls -la /opt/airflow/logs/

# Check task logs
docker compose logs airflow-worker | grep task_id
```

---

## Quick Reference

| Component         | Role                                             |
| ----------------- | ------------------------------------------------ |
| **DAG**           | Workflow definition with tasks and dependencies  |
| **Task**          | Individual unit of work (operator, sensor, etc.) |
| **DAG Run**       | Single execution of a DAG                        |
| **Task Instance** | Single execution of a task                       |
| **Operator**      | Type of task (Bash, Python, Spark, etc.)         |
| **Sensor**        | Task that waits for external event               |
| **Executor**      | Component that runs tasks                        |
| **Scheduler**     | Component that triggers DAG runs                 |

---

## Next Steps

✅ Understand: DAGs define workflow as code  
✅ Understand: Dependencies enforce order  
✅ Understand: Scheduling and retry logic  
✅ Understand: Web UI for monitoring

**When ready**, move to → **Layer 8: Visualization & Exploration (Superset & JupyterLab)**

This is where analysts and stakeholders see the results.
