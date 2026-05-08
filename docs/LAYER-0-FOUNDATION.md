# Layer 0: Foundation — Docker & Environment Setup

> **Your mission**: Understand the container runtime that powers all 14 services and how they network together.

---

## What & Why

### The Problem You're Solving

Running a real data stack traditionally requires:

- 14+ separate servers/VMs
- Complex network configuration
- OS-specific installation headaches
- Different versions conflicting

### The Solution: Docker & Compose

**Docker** = Package each service in its own isolated container (like shipping containers for software)
**Docker Compose** = Orchestrate 14 containers + networking + volumes from a single YAML file

In Data Forge, **one command** spins up your entire data platform.

---

## How Data Forge Uses Docker

### Container = Service

Each service in data-forge gets its own container:

```
minio:9000          → MinIO S3 storage
postgres:5432       → Source database
kafka:9092          → Message broker
airflow-scheduler   → Airflow scheduler process
...and 10 more
```

### Networks (How They Talk)

All containers connect to a **bridge network** (`data-forge`). This lets them:

- Reach each other by hostname: `postgres:5432`, `kafka:9092`
- Be isolated from your host machine (except exposed ports)
- Scale independently

### Volumes (Persistent Storage)

Container filesystems are ephemeral (disappear on `docker compose down`). We use **named volumes** for persistence:

```yaml
volumes:
  postgres_data: # Postgres table data survives restart
  minio_data: # MinIO buckets survive restart
  airflow_dags: # DAG definitions stay put
```

---

## Docker Compose Profiles: Layering the Stack

### Why Profiles?

Starting all 14 services at once = resource nightmare (8GB+ RAM, IO thrashing).

**Profiles** let you start incrementally:

```
TIER 1 (profile: core)
├─ minio, postgres, redis
├─ kafka, schema-registry, debezium
├─ clickhouse, hive-metastore
└─ Total: ~8-10 containers, ~6GB RAM

TIER 2 (profile: airflow)
├─ airflow-scheduler, airflow-worker
├─ airflow-webserver, airflow-triggerer
└─ Total: ~4 containers, ~2GB RAM (depends on core)

TIER 3 (profile: explore)
├─ jupyterlab, superset
└─ Total: ~2 containers, ~2GB RAM (depends on core)

TIER 4 (profile: datagen)
├─ data-generator
└─ Total: ~1 container, ~1GB RAM (depends on core)
```

### How Services Know Their Dependencies

Each service declares `depends_on`:

```yaml
airflow-scheduler:
  depends_on:
    postgres:
      condition: service_started # Wait for postgres to start
    redis:
      condition: service_started
```

This ensures dependency order (Postgres starts before Airflow tries to connect).

---

## Environment Variables: Configuration Without Code Changes

Instead of hardcoding credentials/settings, `.env` file injects them at startup:

```bash
# .env file (git-ignored for security)
POSTGRES_USER=postgres
POSTGRES_PASSWORD=secretpassword
MINIO_ROOT_USER=minio
MINIO_ROOT_PASSWORD=minio123
AIRFLOW_UID=50000
```

When `docker compose up` runs, it substitutes:

```yaml
# docker-compose.yml
environment:
  POSTGRES_USER: ${POSTGRES_USER} # Becomes: postgres
  POSTGRES_PASSWORD: ${POSTGRES_PASSWORD}
```

**Why?** You can commit `docker-compose.yml` to git (no secrets) and keep `.env` local.

---

## Building Custom Container Images

Some services need custom configuration. Data Forge **builds** them instead of pulling pre-made images:

```yaml
minio:
  build:
    context: ./infra/minio # Location of Dockerfile
    dockerfile: Dockerfile
  image: data-forge/minio:latest # Tag for the built image
```

### Example: PostgreSQL Custom Build

```dockerfile
# infra/postgres/Dockerfile
FROM postgres:15-alpine

COPY entrypoint.sh /docker-entrypoint-initdb.d/
COPY init-databases.sh /docker-entrypoint-initdb.d/
```

When it runs:

1. Docker builds from postgres:15 base image
2. Copies init scripts
3. Runs `entrypoint.sh` at startup (creates CDC user, databases)

**Result**: Postgres starts with pre-configured users and schema ready for Debezium CDC.

---

## Health Checks: Knowing When Services Are Ready

A container "started" ≠ "ready to accept traffic".

Example: Postgres container starts in 2 seconds but takes 5 more to initialize the database.

Data Forge uses **health checks**:

```yaml
postgres:
  healthcheck:
    test: ["CMD-SHELL", "pg_isready -U ${POSTGRES_USER}"]
    interval: 10s
    timeout: 5s
    retries: 5
```

This runs every 10s: "Can I connect to postgres?"

- If yes 5 times → `healthy` ✓
- If no → `unhealthy` ✗

Services depending on it can wait for `service_healthy`:

```yaml
airflow-scheduler:
  depends_on:
    postgres:
      condition: service_healthy # Not just "started", but healthy
```

---

## Key Commands You'll Use Constantly

### Start services

```bash
# Start core profile (storage, databases, streaming)
docker compose --profile core up -d

# Add airflow on top
docker compose --profile airflow up -d

# Add exploration tools
docker compose --profile explore up -d

# All services at once (not recommended for dev)
docker compose up -d
```

### Monitor services

```bash
# List all running containers + health status
docker compose ps

# Watch logs in real-time
docker compose logs -f                    # All services
docker compose logs -f postgres           # Just postgres
docker compose logs -f airflow-scheduler  # Just scheduler
```

### Debug a service

```bash
# Execute command inside a container
docker compose exec postgres psql -U postgres -d postgres
docker compose exec minio mc ls minio/

# Shell into a container
docker compose exec airflow bash
```

### Clean up

```bash
# Stop all containers (keep volumes)
docker compose stop

# Stop and remove containers, keep volumes
docker compose down

# Stop, remove containers AND volumes (WARNING: deletes data!)
docker compose down -v
```

### View configuration

```bash
# Show expanded compose file (with ${ENV_VAR} resolved)
docker compose config

# Show what would change before running
docker compose config --services
```

---

## The Startup Sequence: What Happens When You Run `docker compose up`

1. **Read files**: `docker-compose.yml` + `.env`
2. **Resolve variables**: Replace `${VAR}` with `.env` values
3. **Create network**: Create bridge network `data-forge`
4. **Build images**: For services with `build:`, run `docker build`
5. **Create volumes**: Create named volumes (minio_data, postgres_data, etc.)
6. **Start containers in order**:
   - Core services (no dependencies): redis, minio, postgres start first
   - Services that depend on them wait
   - Health checks run continuously
   - Once healthy, dependents start
7. **Output logs**: Real-time container output to your terminal

---

## Troubleshooting Foundation Issues

### "Address already in use"

```
ERROR: for minio Cannot start service minio: listen tcp 0.0.0.0:9000:
bind: address already in use
```

**Fix**: Another service already using port 9000

```bash
lsof -i :9000           # Find what's using it
docker compose down -v  # Stop all data-forge containers
```

### "Service is not healthy"

```
postgres: service hasn't started or exited with code: 1
```

**Debug**:

```bash
docker compose logs postgres  # See initialization errors
docker compose ps            # Check health status
```

### "Container exits immediately"

```bash
# Check the exit code and logs
docker compose logs minio
# Look for initialization errors in output
```

---

## Core Concepts Reference

| Concept          | Meaning                              | In Data Forge                              |
| ---------------- | ------------------------------------ | ------------------------------------------ |
| **Container**    | Isolated process + filesystem        | Each service (postgres, kafka, etc.)       |
| **Image**        | Snapshot/template for a container    | `postgres:15`, `confluentinc/cp-kafka:7.5` |
| **Volume**       | Persistent storage outside container | `postgres_data`, `minio_data`              |
| **Network**      | Communication layer                  | All services talk via network `data-forge` |
| **Service**      | Named container in compose file      | `postgres`, `minio`, `kafka`, etc.         |
| **Profile**      | Conditional services                 | `core`, `airflow`, `explore`, `datagen`    |
| **Health Check** | Periodic test for readiness          | `pg_isready`, `curl localhost:8080`        |

---

## Next Steps

✅ Understand: Docker containers are the building blocks  
✅ Understand: Compose orchestrates them  
✅ Understand: Profiles let you start incrementally

**When ready**, move to → **Layer 1: Storage & Databases**

This is where actual DATA lives. All processing flows through these layers.
