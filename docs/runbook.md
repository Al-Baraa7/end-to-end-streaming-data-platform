# Operations & End-to-End Execution Runbook

**Module 4** — Sports Streaming Platform (`RSL`, `Kings_Cup`)
**Last Updated**: December 2026

> **Domain**: Sports streaming / video-on-demand platform. No fitness, gym, or workout concepts exist in this system.

---
## Table of Contents

- [Operations \& End-to-End Execution Runbook](#operations--end-to-end-execution-runbook)
  - [Table of Contents](#table-of-contents)
  - [1. Prerequisites \& Environment Setup](#1-prerequisites--environment-setup)
    - [1.1 Host Environment (Windows)](#11-host-environment-windows)
    - [1.2 Docker Compose Services](#12-docker-compose-services)
    - [1.3 Environment Variables (`.env`)](#13-environment-variables-env)
    - [1.4 Start Infrastructure](#14-start-infrastructure)
    - [1.5 Inside Spark/Jupyter Container](#15-inside-sparkjupyter-container)
  - [2. End-to-End Pipeline Execution Order](#2-end-to-end-pipeline-execution-order)
    - [Step 1 — Simulation (Host/Windows)](#step-1--simulation-hostwindows)
    - [Step 2 — Bronze Layer (Inside Container)](#step-2--bronze-layer-inside-container)
    - [Step 3 — Silver Layer (Inside Container)](#step-3--silver-layer-inside-container)
    - [Step 4 — Gold Layer (Inside Container)](#step-4--gold-layer-inside-container)
    - [Step 5 — Gold Validation (Inside Container)](#step-5--gold-validation-inside-container)
    - [Step 6 — DuckDB Analytics Serving (Inside Container / Jupyter)](#step-6--duckdb-analytics-serving-inside-container--jupyter)
    - [Step 7 — Power BI Refresh](#step-7--power-bi-refresh)
  - [3. Idempotency, Re-Run \& Failure Recovery Strategy](#3-idempotency-re-run--failure-recovery-strategy)
    - [3.1 Write Mode Reference](#31-write-mode-reference)
    - [3.2 Safe Partition Re-Runs](#32-safe-partition-re-runs)
    - [3.3 Kafka Checkpoint Handling](#33-kafka-checkpoint-handling)
    - [3.4 Failure Recovery by Stage](#34-failure-recovery-by-stage)
  - [4. Troubleshooting Guide](#4-troubleshooting-guide)
    - [4.1 Kafka SSL Certificate Errors](#41-kafka-ssl-certificate-errors)
    - [4.2 MinIO S3A Connection Failures](#42-minio-s3a-connection-failures)
    - [4.3 Spark Timestamp Precision](#43-spark-timestamp-precision)
    - [4.4 DuckDB `httpfs` Setup](#44-duckdb-httpfs-setup)
    - [4.5 Power BI `(Blank)` Values](#45-power-bi-blank-values)
  - [Quick Reference: One-Liner Execution Summary](#quick-reference-one-liner-execution-summary)

---
## 1. Prerequisites & Environment Setup

### 1.1 Host Environment (Windows)

**Required Software**:
- Python 3.10+
- `pip` with `pytest` installed
- Docker Desktop with Docker Compose
- Git

**Host Execution Entry Points**:
| Task | Command | Environment |
|------|---------|-------------|
| Run simulation | `py -m scripts.simulation.run_simulation --dry-run` | Host (Windows) |
| Run simulation (full) | `py -m scripts.simulation.run_simulation --users 10000 --videos 10000 --events 100000` | Host (Windows) |
| Run test suite | `py -m pytest tests/simulator/ -v` | Host (Windows) |

**Test Suite**: 30 tests across 8 files in `tests/simulator/`. Expected result: 30/30 passing.

---

### 1.2 Docker Compose Services

**File**: `docker-compose.yml`

| Service | Image | Ports | Role | Notes |
|---------|-------|-------|------|-------|
| `mongo` | `mongo:7` | 27017 | MongoDB document store | Source for Silver `videos` |
| `postgres` | `postgres:16` | 5432 | PostgreSQL operational DB | Source for Silver `users`, `subscription`, `payments`, `plan_pricing` |
| `minio` | `minio/minio:RELEASE.2025-04-22T22-12-26Z` | 9000, 9001 | S3-compatible object storage | Bronze/Silver/Gold layer storage; Console on 9001 |
| `spark-master` | Docker build (`spark-base`) | 8080, 7077 | Spark master | Orchestrates Spark jobs |
| `spark-worker` | Docker build (`spark-base`) | 8081 | Spark worker | 2 cores, 2GB memory |
| `jupyter` | Docker build (`jupyter`) | 8888 | Jupyter Lab | Silver/Gold jobs, DuckDB notebook; PYTHONPATH=/home/jovyan/work |

**External Dependency** (not in docker-compose):
- **Aiven Cloud Kafka** — topic `video_interactions`, SSL required
- **SSL Certificates**: `ca.pem`, `service.cert`, `service.key` must be present on the host and mounted/accessible for the Kafka Bronze connector

---

### 1.3 Environment Variables (`.env`)

Create a `.env` file in the project root with at minimum:

| Variable | Description | Example |
|----------|-------------|---------|
| `DB_USER` | PostgreSQL username | `postgres` |
| `DB_PASSWORD` | PostgreSQL password | `postgres` |
| `DB_NAME` | PostgreSQL database name | `platform_db` |
| `DBM_HOST` | MongoDB host | `localhost` |
| `DBM_PORT` | MongoDB port | `27017` |
| `INGESTION_DATE` | Override ingestion date (YYYY-MM-DD) | `2026-12-02` |

> **Note**: `docker-compose.yml` references `${DB_USER}`, `${DB_PASSWORD}`, `${DB_NAME}` for the PostgreSQL service. If `.env` is missing, Docker Compose will use empty values and PostgreSQL may fail to initialize.

---

### 1.4 Start Infrastructure

```bash
# From project root
docker-compose up -d
```

Verify services are healthy before proceeding:
- MinIO Console: http://localhost:9001 (login: `minio` / `minio123`)
- Spark Master UI: http://localhost:8080
- Spark Worker UI: http://localhost:8081
- Jupyter Lab: http://localhost:8888
- PostgreSQL: localhost:5432
- MongoDB: localhost:27017

---

### 1.5 Inside Spark/Jupyter Container

To execute Bronze, Silver, Gold, and Validation commands, enter the Jupyter container:

```bash
docker exec -it jupyter bash
```

Inside the container, the working directory is `/home/jovyan/work` and `PYTHONPATH` is set. All Python modules under `scripts/` are importable.

---

## 2. End-to-End Pipeline Execution Order

The pipeline must be executed in the following order. Each stage depends on the previous stage's output being written to MinIO.

> **All container commands assume you are inside the `jupyter` container** (`docker exec -it jupyter bash`).

### Step 1 — Simulation (Host/Windows)

Generate deterministic source data (Seed=42) into PostgreSQL, MongoDB, and Kafka.

```bash
# Dry run (validate configuration without writing)
py -m scripts.simulation.run_simulation --dry-run

# Full simulation run
py -m scripts.simulation.run_simulation --users 10000 --videos 10000 --events 100000
```

**Verification**: Confirm data landed in source systems before proceeding:
- PostgreSQL: `users`, `subscription`, `payments`, `plan_pricing` tables populated
- MongoDB: `platform_db.videos` collection populated
- Kafka (Aiven): `video_interactions` topic receiving messages

### Step 2 — Bronze Layer (Inside Container)

Extract raw data from source systems into MinIO Bronze landing zone.

**PostgreSQL → Bronze**:
```bash
python3 scripts/storage/bronze/postgres_to_bronze.py
```
- Reads: `users`, `subscription`, `payments`, `plan_pricing` via JDBC
- Write mode: `overwrite` per `ingestion_date` partition
- Path: `s3a://.../bronze/postgres/ingestion_date=YYYY-MM-DD/{table}/`

**MongoDB → Bronze**:
```bash
python3 scripts/storage/bronze/mongo_to_bronze.py
```
- Reads: `videos` collection from `platform_db`
- Write mode: `overwrite` per `ingestion_date` partition
- Path: `s3a://.../bronze/mongo/ingestion_date=YYYY-MM-DD/videos/`

**Kafka → Bronze**:
```bash
python3 scripts/storage/bronze/kafka_to_bronze.py
```
- Reads: `video_interactions` topic from Aiven Cloud Kafka (SSL)
- SSL certs required: `ca.pem`, `service.cert`, `service.key`
- Write mode: `append` streaming sink to Parquet
- Path: `s3a://.../bronze/kafka/ingestion_date=YYYY-MM-DD/`
- Checkpoint: `s3a://.../bronze/kafka/checkpoint/`

**Verification**: List Bronze partitions in MinIO Console (http://localhost:9001).

### Step 3 — Silver Layer (Inside Container)

Transform raw Bronze data into cleansed, conformed Silver tables with DQ flags.

> **Execution Note (v1.0 vs. Scheduled CLI)**: During v1.0 execution, Silver transformations were run directly via `transforms/*.py` (driven by the `INGESTION_DATE` environment variable). The CLI job wrappers under `scripts/storage/silver/jobs/*.py` are also implemented and structured for `--ingestion-date` parameterized scheduling (e.g., future Airflow DAGs).

**PostgreSQL Silver**:
```bash
# Direct transform execution (used in v1.0)
INGESTION_DATE=2026-12-02 python3 scripts/storage/silver/transforms/postgres.py

# Scheduled CLI job wrapper (Airflow-ready)
python3 -m scripts.storage.silver.jobs.postgres_silver --ingestion-date 2026-12-02
```
- Transforms: `users`, `subscriptions`, `payments`
- Output: `silver/postgres/users`, `silver/postgres/subscriptions`, `silver/postgres/payments`
- Write mode: `overwrite` per `ingestion_date` partition

**MongoDB Silver**:
```bash
# Direct transform execution (used in v1.0)
INGESTION_DATE=2026-12-02 python3 scripts/storage/silver/transforms/mongo.py

# Scheduled CLI job wrapper (Airflow-ready)
python3 -m scripts.storage.silver.jobs.mongo_silver --ingestion-date 2026-12-02
```
- Transforms: `videos` (flattens structs, applies 17 `flag_*` DQ flags)
- Output: `silver/mongo/videos`
- Write mode: `overwrite` per `ingestion_date` partition

**Kafka Silver**:
```bash
# Direct transform execution (used in v1.0)
INGESTION_DATE=2026-12-02 python3 scripts/storage/silver/transforms/kafka.py

# Scheduled CLI job wrapper (Airflow-ready)
python3 -m scripts.storage.silver.jobs.kafka_silver --ingestion-date 2026-12-02
```
- Transforms: `events` (parses JSON, applies 13 `dq_*` DQ flags)
- Output: `silver/kafka/events`
- Write mode: `overwrite` (flat table, no partitioning)

**Verification**: Confirm Silver tables exist and row counts are non-zero.

### Step 4 — Gold Layer (Inside Container)

Build the 11-table star schema in dependency order.

**Dimensions (overwrite)**:
```bash
python3 scripts/storage/gold/dim_date.py
python3 scripts/storage/gold/dim_user.py
python3 scripts/storage/gold/dim_device.py
python3 scripts/storage/gold/dim_plan_pricing.py
python3 scripts/storage/gold/dim_match.py
python3 scripts/storage/gold/dim_video.py
```

**Facts (append for atomic, overwrite for daily aggregates)**:
```bash
python3 scripts/storage/gold/fact_event.py
python3 scripts/storage/gold/fact_subscription.py
python3 scripts/storage/gold/fact_payment.py
python3 scripts/storage/gold/fact_user_daily.py
python3 scripts/storage/gold/fact_video_engagement.py
```

**Dependency Order**: `dim_date` → `dim_user` → `dim_device` → `dim_plan_pricing` → `dim_match` → `dim_video` → `fact_event` → `fact_subscription` → `fact_payment` → `fact_user_daily` → `fact_video_engagement`

> **Note**: `dim_video` depends on `dim_match`. `fact_event` depends on all four dimensions (`dim_user`, `dim_video`, `dim_device`, `dim_date`). `fact_subscription` depends on `dim_user` and `dim_plan_pricing`. `fact_payment` depends on `fact_subscription` and `dim_plan_pricing`. Daily aggregates depend on `fact_event`.

### Step 5 — Gold Validation (Inside Container)

Run the 93-check Gold validation suite before serving to analytics.

```bash
# Full validation (all suites)
python3 -m scripts.storage.gold.validation.run_validation --suite all --verbose

# Schema checks only (22 checks)
python3 -m scripts.storage.gold.validation.run_validation --suite schema --fail-fast

# PK/FK integrity checks only (25 checks)
python3 -m scripts.storage.gold.validation.run_validation --suite keys

# Business rule checks only (46 checks)
python3 -m scripts.storage.gold.validation.run_validation --suite business
```

**Suites**:
| Suite | Checks | Coverage |
|-------|--------|----------|
| `schema` | 22 | Table existence, row counts > 0, schema conformance (11 tables) |
| `keys` | 25 | Primary key uniqueness, foreign key integrity (14 relationships) |
| `business` | 46 | Revenue consistency, payment validation, event quality, engagement reconciliation, user daily rollup, date partition alignment, device/video consistency |
| `all` | 93 | Combined all three suites |

**Exit Code**: Non-zero on any failure. Fix issues before proceeding to analytics.

### Step 6 — DuckDB Analytics Serving (Inside Container / Jupyter)

Materialize `analytics.duckdb` from Gold Parquet files on MinIO.

**Notebook**: `scripts/analytics_zone/dk.ipynb`

**Steps**:
1. Install DuckDB: `pip install duckdb`
2. Connect: `con = duckdb.connect("/home/jovyan/work/analytics.duckdb")`
3. Configure S3/MinIO access:
   ```sql
   INSTALL httpfs;
   LOAD httpfs;
   SET s3_endpoint='minio:9000';
   SET s3_access_key_id='minio';
   SET s3_secret_access_key='minio123';
   SET s3_use_ssl=false;
   SET s3_url_style='path';
   ```
4. Load all 11 Gold tables:
   ```sql
   CREATE OR REPLACE TABLE {table_name} AS
   SELECT *
   FROM read_parquet('s3a://end-to-end-streaming-data-platform-gold/{table_name}/**/*.parquet', hive_partitioning = true)
   ```
5. Run FK integrity checks (expect 0 orphans except known bounded anomalies)

**Verified Row Counts** (representative run):
| Table | Rows |
|-------|------|
| `dim_user` | 9,737 |
| `dim_plan_pricing` | 5 |
| `dim_device` | 3 |
| `dim_date` | 1,095 |
| `dim_match` | 3,335 |
| `dim_video` | 9,362 |
| `fact_subscription` | 11,198 |
| `fact_payment` | 6,496 |
| `fact_event` | 7,318 |
| `fact_video_engagement` | 4,233 |
| `fact_user_daily` | 4,700 |

**Known Bounded Orphans** (within guardrails):
- `fact_event → dim_user`: 194 orphans (guardrail: `user_sk_mapping_rate ≥ 95%`)
- `fact_event → dim_video`: 156 orphans (guardrail: `video_sk_mapping_rate ≥ 90%`)
- `fact_subscription → dim_plan_pricing`: 246 orphans (guardrail: `price_mismatch_flag_rate ≤ 5%`)
- All other FKs: 0 orphans

### Step 7 — Power BI Refresh

Open `scripts/analytics_zone/sports_Analytics.pbix` in Power BI Desktop and refresh to pull the latest data from `analytics.duckdb` (or directly from the Gold Parquet files via DuckDB/SQL connectivity).

**KPIs refreshed**: Active ARR, Active MRR, Active Subscriptions, Collected Revenue, Billing Mismatch Rate, Total Event Plays, Total Watch Hours, Average DAU, Average Watch Duration, Completion Rate.

---

## 3. Idempotency, Re-Run & Failure Recovery Strategy

### 3.1 Write Mode Reference

| Table | Type | Write Mode | Partition Column | Re-Run Safety |
|-------|------|------------|------------------|---------------|
| `dim_date` | Dimension | `overwrite` | None | Safe — full snapshot refresh |
| `dim_user` | Dimension | `overwrite` | None | Safe — full snapshot refresh |
| `dim_device` | Dimension | `overwrite` | None | Safe — static master |
| `dim_plan_pricing` | Dimension | `overwrite` | None | Safe — hardcoded matrix |
| `dim_match` | Dimension | `overwrite` | None | Safe — full snapshot refresh |
| `dim_video` | Dimension | `overwrite` | None | Safe — full snapshot refresh |
| `fact_event` | Fact | `append` | `date_sk` | Idempotent per date partition |
| `fact_subscription` | Fact | `append` | `start_date_day` | Idempotent per date partition |
| `fact_payment` | Fact | `append` | `payment_date_day` | Idempotent per date partition |
| `fact_user_daily` | Fact | `overwrite` | `date_sk` | Safe — daily snapshot refresh |
| `fact_video_engagement` | Fact | `overwrite` | `date_sk` | Safe — daily snapshot refresh |

### 3.2 Safe Partition Re-Runs

**Dimensions**: Always `overwrite` — safe to re-run at any time. Latest snapshot wins (SCD Type 1).

**Atomic Facts** (`fact_event`, `fact_subscription`, `fact_payment`): Use `mode("append")` partitioned by date. To re-run a specific date:
1. Manually delete the affected partition from MinIO before re-running, OR
2. Accept duplicate rows if re-running without partition cleanup (append-only behavior)

**Daily Aggregates** (`fact_user_daily`, `fact_video_engagement`): Use `mode("overwrite")` partitioned by `date_sk`. Safe to re-run any date — full partition replacement.

### 3.3 Kafka Checkpoint Handling

The Kafka Bronze streaming job uses a checkpoint directory:
- Path: `builder.bronze_kafka_checkpoint()`

**On Failure/Re-run**: If the streaming job fails and you need to reprocess from the beginning:
1. Delete the Kafka Bronze checkpoint directory from MinIO
2. Ensure Kafka topic retention covers the reprocessing window
3. Re-run `kafka_to_bronze.py` with `startingOffsets="earliest"`

**Warning**: Deleting checkpoints while the job is running will cause the streaming query to fail. Stop the job first.

### 3.4 Failure Recovery by Stage

| Stage | Failure Point | Recovery Action |
|-------|--------------|-----------------|
| Simulation | Data generation fails | Re-run with `--dry-run` to validate, then full run. Seed=42 ensures deterministic output. |
| Bronze | JDBC/Mongo/Kafka read fails | Verify source services are up. Check `.env` credentials. For Kafka, verify SSL certs exist. |
| Silver | Transform fails | Check DQ flag column names match Silver schema. Verify Bronze partitions exist. |
| Gold | Dimension build fails | Run dimensions in dependency order. `dim_video` requires `dim_match` first. |
| Gold | Fact build fails | `fact_payment` requires `fact_subscription` to exist first. |
| Validation | 93-check suite fails | Review violation details. Fix upstream data quality before proceeding. |
| DuckDB | `httpfs` S3 access fails | Verify MinIO is running on port 9000. Check `s3_url_style='path'` and `s3_use_ssl=false`. |

---

## 4. Troubleshooting Guide

### 4.1 Kafka SSL Certificate Errors

**Symptoms**: `kafka_to_bronze.py` fails with SSL handshake errors or missing certificate file errors.

**Root Cause**: Aiven Cloud Kafka requires SSL. The Bronze connector expects `ca.pem`, `service.cert`, and `service.key` to be accessible.

**Fix**:
1. Confirm the three cert files exist on the host and are mounted into the container
2. Verify the Spark job references the correct certificate paths
3. Check `kafka.security.protocol=SSL` is set in the Kafka read configuration
4. Confirm the Aiven Kafka endpoint and topic `video_interactions` are reachable

### 4.2 MinIO S3A Connection Failures

**Symptoms**: Spark jobs fail writing to or reading from `s3a://...` paths with `NoSuchBucket` or `AccessDenied` errors.

**Root Cause**: MinIO service not running, incorrect credentials, or S3A endpoint misconfiguration.

**Fix**:
1. Verify MinIO container is healthy: `docker-compose logs minio`
2. Confirm MinIO is accessible at http://localhost:9000 (API) and http://localhost:9001 (Console)
3. Default credentials: `minio` / `minio123`
4. In DuckDB `httpfs` setup, ensure: `s3_url_style='path'`, `s3_use_ssl=false`, `s3_endpoint='minio:9000'`
5. From inside the container, MinIO is reachable at hostname `minio` (Docker Compose service name), not `localhost`

### 4.3 Spark Timestamp Precision

**Symptoms**: Timestamp columns from PostgreSQL or Kafka show unexpected precision loss or `NULL` values after transformation.

**Root Cause**: Spark timestamp handling may truncate nanosecond precision or fail to parse certain timestamp formats.

**Fix**:
1. In Silver Kafka transforms, `to_timestamp()` is attempted with two format patterns; invalid timestamps become `NULL` and are flagged with `dq_invalid_timestamp`
2. Verify source timestamp formats match expected patterns
3. Check `dq_timestamp_pre_simulation` and `dq_timestamp_post_simulation` flags for out-of-range timestamps
4. For PostgreSQL JDBC reads, confirm timestamp columns are read as `TimestampType`, not `StringType`

### 4.4 DuckDB `httpfs` Setup

**Symptoms**: `read_parquet('s3a://...')` fails in the DuckDB notebook with filesystem or credential errors.

**Root Cause**: `httpfs` extension not installed/loaded, or S3 credentials not configured.

**Fix**:
1. Run `INSTALL httpfs;` then `LOAD httpfs;` in DuckDB
2. Configure all six S3 settings (endpoint, access key, secret key, SSL, URL style)
3. Use `minio:9000` as the endpoint when running inside the container (Docker service name)
4. Use `s3_url_style='path'` for MinIO compatibility
5. Verify the bucket `end-to-end-streaming-data-platform-gold` exists in MinIO

### 4.5 Power BI `(Blank)` Values

**Symptoms**: Power BI visuals show `(Blank)` for dimension attributes joined to fact tables.

**Root Cause**: Gold facts use `LEFT JOIN` to dimensions; unmatched surrogate keys remain `NULL` (not `-1`). Power BI displays `NULL` dimension keys as `(Blank)`.

**Known Bounded Orphans** (documented, within guardrails):
- `fact_event → dim_user`: 194 orphans (users dropped by Entity Quality Gate; events keep `user_sk = NULL`)
- `fact_event → dim_video`: 156 orphans (videos dropped by Entity Quality Gate; events keep `video_sk = NULL`)
- `fact_subscription → dim_plan_pricing`: 246 orphans (`INVALID_PLAN` anomaly records; `price_mismatch_flag = True`)

**Fix**:
1. In Power BI, use "Treat blank as zero" or filter out blanks where appropriate
2. Create DAX measures with `DIVIDE(..., ..., 0)` to avoid blank propagation
3. Add a visual-level filter to exclude `(Blank)` dimension members if they should not appear
4. Investigate upstream DQ flags if orphan counts exceed the guardrails (`user_sk_mapping_rate ≥ 95%`, `video_sk_mapping_rate ≥ 90%`, `price_mismatch_flag_rate ≤ 5%`)

---

## Quick Reference: One-Liner Execution Summary

```bash
# 1. Start infrastructure
docker-compose up -d

# 2. Simulation (Host)
py -m scripts.simulation.run_simulation --users 10000 --videos 10000 --events 100000

# 3. Enter container
docker exec -it jupyter bash

# 4. Bronze
python3 scripts/storage/bronze/postgres_to_bronze.py
python3 scripts/storage/bronze/mongo_to_bronze.py
python3 scripts/storage/bronze/kafka_to_bronze.py

# 5. Silver
python3 scripts/storage/silver/jobs/postgres_silver.py
python3 scripts/storage/silver/jobs/mongo_silver.py
python3 scripts/storage/silver/jobs/kafka_silver.py

# 6. Gold (dependency order)
python3 scripts/storage/gold/dim_date.py
python3 scripts/storage/gold/dim_user.py
python3 scripts/storage/gold/dim_device.py
python3 scripts/storage/gold/dim_plan_pricing.py
python3 scripts/storage/gold/dim_match.py
python3 scripts/storage/gold/dim_video.py
python3 scripts/storage/gold/fact_event.py
python3 scripts/storage/gold/fact_subscription.py
python3 scripts/storage/gold/fact_payment.py
python3 scripts/storage/gold/fact_user_daily.py
python3 scripts/storage/gold/fact_video_engagement.py

# 7. Validate (93 checks)
python3 -m scripts.storage.gold.validation.run_validation --suite all --verbose

# 8. DuckDB serving
# Run scripts/analytics_zone/dk.ipynb cells

# 9. Power BI
# Refresh scripts/analytics_zone/sports_Analytics.pbix
```

---

*Runbook generated from actual repository inspection. All paths, commands, write modes, table names, and known issues reflect the current implementation as of December 2026. Domain: Sports Streaming Platform (`RSL`, `Kings_Cup`).*
