
# Data Architecture & Pipelines Blueprint

**Module 2** — End-to-end Medallion Architecture for the Sports Streaming Platform

> **Status**: Production-Grade Specification
> **Version**: 1.0
> **Last Updated**: December 2026

---
## Table of Contents

- [Data Architecture \& Pipelines Blueprint](#data-architecture--pipelines-blueprint)
  - [Table of Contents](#table-of-contents)
  - [1. High-Level System Architecture](#1-high-level-system-architecture)
    - [1.1 End-to-End Data Flow](#11-end-to-end-data-flow)
    - [1.2 Core Architectural Principles](#12-core-architectural-principles)
  - [2. Pipeline Design per Source](#2-pipeline-design-per-source)
    - [2.1 PostgreSQL (Operational Data)](#21-postgresql-operational-data)
      - [Bronze Extraction (`scripts/storage/bronze/postgres_to_bronze.py`)](#bronze-extraction-scriptsstoragebronzepostgres_to_bronzepy)
      - [Silver Transformation (`scripts/storage/silver/transforms/postgres.py`)](#silver-transformation-scriptsstoragesilvertransformspostgrespy)
      - [Silver Write (`scripts/storage/silver/jobs/postgres_silver.py`)](#silver-write-scriptsstoragesilverjobspostgres_silverpy)
    - [2.2 MongoDB (Event Store)](#22-mongodb-event-store)
      - [Bronze Extraction (`scripts/storage/bronze/mongo_to_bronze.py`)](#bronze-extraction-scriptsstoragebronzemongo_to_bronzepy)
      - [Silver Transformation (`scripts/storage/silver/transforms/mongo.py`)](#silver-transformation-scriptsstoragesilvertransformsmongopy)
      - [Silver Write](#silver-write)
    - [2.3 Kafka (Video Event Stream)](#23-kafka-video-event-stream)
      - [Bronze Extraction (`scripts/storage/bronze/kafka_to_bronze.py`)](#bronze-extraction-scriptsstoragebronzekafka_to_bronzepy)
      - [Silver Transformation (`scripts/storage/silver/transforms/kafka.py`)](#silver-transformation-scriptsstoragesilvertransformskafkapy)
      - [Silver Write](#silver-write-1)
  - [3. Medallion Storage \& Gold Star Schema Design](#3-medallion-storage--gold-star-schema-design)
    - [3.1 Storage Layout](#31-storage-layout)
    - [3.2 Surrogate Key Strategy](#32-surrogate-key-strategy)
    - [3.3 Foreign Key Behavior](#33-foreign-key-behavior)
    - [3.4 Entity Quality Gates (Gold Layer)](#34-entity-quality-gates-gold-layer)
  - [4. Gold Star Schema — 11 Tables (6 Dimensions + 5 Facts)](#4-gold-star-schema--11-tables-6-dimensions--5-facts)
    - [4.1 ER Diagram](#41-er-diagram)
    - [4.2 Table Descriptions](#42-table-descriptions)
    - [4.3 Build Order (Dependencies)](#43-build-order-dependencies)
  - [5. Data Quality \& Validation Architecture](#5-data-quality--validation-architecture)
    - [5.1 Multi-Layer Validation Framework](#51-multi-layer-validation-framework)
    - [5.2 Silver DQ Flag Taxonomy](#52-silver-dq-flag-taxonomy)
    - [5.3 Gold Validation Suite (93 Checks)](#53-gold-validation-suite-93-checks)
    - [5.4 DuckDB Serving Layer (`scripts/analytics_zone/dk.ipynb`)](#54-duckdb-serving-layer-scriptsanalytics_zonedkipynb)
  - [6. Infrastructure (docker-compose.yml)](#6-infrastructure-docker-composeyml)
  - [7. Simulation Engine (Deterministic, Seed=42)](#7-simulation-engine-deterministic-seed42)
  - [8. Test Suite](#8-test-suite)
  - [9. End-to-End Data Lineage (Simulation-to-BI)](#9-end-to-end-data-lineage-simulation-to-bi)
    - [9.1 Entity \& Table Lineage (`Simulation → Source → Bronze → Silver → Gold → DuckDB`)](#91-entity--table-lineage-simulation--source--bronze--silver--gold--duckdb)
    - [9.2 Source-to-Target Column Lineage (`Raw Source → Silver Transform → Gold Star Schema`)](#92-source-to-target-column-lineage-raw-source--silver-transform--gold-star-schema)
      - [Source 1: PostgreSQL `users` → Silver `users` → Gold `dim_user`](#source-1-postgresql-users--silver-users--gold-dim_user)
      - [Source 2: PostgreSQL `subscription` → Silver `subscriptions` → Gold `dim_plan_pricing` + `fact_subscription`](#source-2-postgresql-subscription--silver-subscriptions--gold-dim_plan_pricing--fact_subscription)
      - [Source 3: PostgreSQL `payments` → Silver `payments` → Gold `fact_payment`](#source-3-postgresql-payments--silver-payments--gold-fact_payment)
      - [Source 4: MongoDB `videos` → Silver `videos` → Gold `dim_match` + `dim_video`](#source-4-mongodb-videos--silver-videos--gold-dim_match--dim_video)
      - [Source 5: Kafka `video_interactions` → Silver `events` → Gold `fact_event`, `fact_user_daily`, `fact_video_engagement`](#source-5-kafka-video_interactions--silver-events--gold-fact_event-fact_user_daily-fact_video_engagement)
    - [9.3 Metric \& KPI Lineage (`Power BI → Gold → Silver → Simulation Origin`)](#93-metric--kpi-lineage-power-bi--gold--silver--simulation-origin)
  - [9. End-to-End Data Lineage (Simulation-to-BI)](#9-end-to-end-data-lineage-simulation-to-bi-1)
    - [9.1 Entity \& Table Lineage (`Simulation → Source → Bronze → Silver → Gold → DuckDB`)](#91-entity--table-lineage-simulation--source--bronze--silver--gold--duckdb-1)
    - [9.2 Source-to-Target Column Lineage (`Raw Source → Silver Transform → Gold Star Schema`)](#92-source-to-target-column-lineage-raw-source--silver-transform--gold-star-schema-1)
      - [Source 1: PostgreSQL `users` → Silver `users` → Gold `dim_user`](#source-1-postgresql-users--silver-users--gold-dim_user-1)
      - [Source 2: PostgreSQL `subscription` → Silver `subscriptions` → Gold `dim_plan_pricing` + `fact_subscription`](#source-2-postgresql-subscription--silver-subscriptions--gold-dim_plan_pricing--fact_subscription-1)
      - [Source 3: PostgreSQL `payments` → Silver `payments` → Gold `fact_payment`](#source-3-postgresql-payments--silver-payments--gold-fact_payment-1)
      - [Source 4: MongoDB `videos` → Silver `videos` → Gold `dim_match` + `dim_video`](#source-4-mongodb-videos--silver-videos--gold-dim_match--dim_video-1)
      - [Source 5: Kafka `video_interactions` → Silver `events` → Gold `fact_event`, `fact_user_daily`, `fact_video_engagement`](#source-5-kafka-video_interactions--silver-events--gold-fact_event-fact_user_daily-fact_video_engagement-1)
    - [9.3 Metric \& KPI Lineage (`Power BI → Gold → Silver → Simulation Origin`)](#93-metric--kpi-lineage-power-bi--gold--silver--simulation-origin-1)
  - [Appendix: Key File References](#appendix-key-file-references)

---
## 1. High-Level System Architecture

### 1.1 End-to-End Data Flow

```mermaid
flowchart LR
    subgraph SIM["🎮 Simulation & Sources"]
        SIM_POSTGRES["🐘 PostgreSQL\nOperational DB\n(users, subscriptions,\n payments, plan_pricing)"]
        SIM_MONGO["🍃 MongoDB\nDocument Store\n(videos)"]
        SIM_KAFKA["📨 Kafka (Aiven Cloud)\nStreaming Topic\n(video_interactions)"]
        SIM_ENGINE["🧪 Simulation Engine\nDeterministic Seed=42\n8 Phases, 4 Quality Gates"]
    end

    subgraph BRONZE["🪣 Bronze Layer (Raw Landing)"]
        BR_MINIO["🪣 MinIO (S3 API)\nObject Storage\ns3a://.../bronze/"]
        BR_POSTGRES["📦 bronze.postgres_*\nRaw JDBC Snapshots"]
        BR_MONGO["📦 bronze.mongo_*\nRaw Video Documents"]
        BR_KAFKA["📦 bronze.kafka_*\nRaw Event Stream"]
    end

    subgraph SILVER["⚡ Silver Layer (Cleansed & Conformed)"]
        SPARK["⚡ PySpark\nDistributed Processing"]
        SL_POSTGRES["📊 silver.postgres_*\nUsers, Subscriptions,\nPayments (cleaned)"]
        SL_MONGO["📊 silver.mongo_*\nVideos (flattened,\n17 DQ flags)"]
        SL_KAFKA["📊 silver.kafka_*\nEvents (parsed,\n13 DQ flags)"]
    end

    subgraph GOLD["🏆 Gold Layer (Star Schema)"]
        GOLD_SPARK["⚡ PySpark\nDimensional Modeling"]
        DIM["📐 6 Dimension Tables\n• dim_date\n• dim_user\n• dim_device\n• dim_plan_pricing\n• dim_video\n• dim_match"]
        FACT["📈 5 Fact Tables\n• fact_event\n• fact_payment\n• fact_subscription\n• fact_user_daily\n• fact_video_engagement"]
    end

    subgraph ANALYTICS["📊 Analytics & BI"]
        DUCKDB["🦆 DuckDB\nAnalytics Warehouse\nscripts/analytics_zone/dk.ipynb"]
        POWERBI["📊 Power BI\nExecutive Dashboards\n(sports_Analytics.pbix)"]
    end

    SIM_ENGINE -->|"Generates\nDeterministic Data\n(seed=42)"| SIM_POSTGRES
    SIM_ENGINE -->|"Generates\nDeterministic Data\n(seed=42)"| SIM_MONGO
    SIM_ENGINE -->|"Produces\nKafka Events"| SIM_KAFKA

    SIM_POSTGRES -->|"JDBC Read\nspark.read.jdbc"| BR_POSTGRES
    SIM_MONGO -->|"Spark Mongo Reader"| BR_MONGO
    SIM_KAFKA -->|"Spark Streaming\nspark.readStream.kafka"| BR_KAFKA

    BR_POSTGRES --> BR_MINIO
    BR_MONGO --> BR_MINIO
    BR_KAFKA --> BR_MINIO

    BR_MINIO -->|"spark.read.parquet"| SPARK
    SPARK --> SL_POSTGRES
    SPARK --> SL_MONGO
    SPARK --> SL_KAFKA

    SL_POSTGRES -->|"spark.read.parquet"| GOLD_SPARK
    SL_MONGO -->|"spark.read.parquet"| GOLD_SPARK
    SL_KAFKA -->|"spark.read.parquet"| GOLD_SPARK
    GOLD_SPARK --> DIM
    GOLD_SPARK --> FACT

    DIM -->|"read_parquet\nCOPY INTO"| DUCKDB
    FACT -->|"read_parquet\nCOPY INTO"| DUCKDB
    DUCKDB -->|"SQL Query"| POWERBI
```

### 1.2 Core Architectural Principles

| Principle | Implementation | Rationale |
|-----------|---------------|-----------|
| **Determinism (Seed=42)** | Single `RandomProvider(seed=42)` shared across all simulation modules; bit-for-bit replay verified by `tests/simulator/test_deterministic.py` | Reproducible pipelines, deterministic testing, CI/CD parity |
| **Idempotency** | Bronze: `mode("overwrite")` per ingestion_date partition; Silver: `mode("overwrite")` per partition; Gold: SCD Type 1 `mode("overwrite")` for dims, `mode("append")` for partitioned facts | Safe re-runs, no duplicate corruption |
| **Decoupled Storage & Compute** | MinIO (S3) for all persistent layers; PySpark (ephemeral Spark on Docker) for compute; DuckDB (embedded) for serving layer | Independent scaling, cloud-agnostic local dev |
| **Medallion Progression** | Bronze (raw) → Silver (clean + DQ flags) → Gold (modeled star schema) with strict layer boundaries | Clear ownership, data contracts, incremental quality improvement |
| **Fail-Fast Quality Gates** | Simulation Gates I–IV; Silver DQ flags; Gold Entity Quality Gates; DuckDB FK integrity checks; 93-check Gold validation suite | Early detection, data trust, SLA compliance |
| **Intentional Referential Incompleteness** | Facts use `LEFT JOIN` to dimensions; unmatched FKs remain `NULL` (not `-1`); bounded by validation guardrails (e.g., `user_sk_mapping_rate ≥ 95%`) | Business continuity, graceful degradation, audit trail |

---

## 2. Pipeline Design per Source

### 2.1 PostgreSQL (Operational Data)

**Source System**: `postgres:16` (Docker), tables: `users`, `subscription`, `payments`, `plan_pricing`

| Table | Business Key | Key Columns |
|-------|-------------|-------------|
| `users` | `user_id` | `user_id`, `email`, `country`, `created_at`, `last_login`, `account_status` |
| `subscription` | `subscription_id` | `subscription_id`, `user_id`, `plan_type`, `start_date`, `end_date`, `is_active`, `auto_renew` |
| `payments` | `payment_id` | `payment_id`, `subscription_id`, `user_id`, `amount`, `currency`, `payment_date`, `payment_status`, `attempt_no`, `billing_reason` |
| `plan_pricing` | (reference seed) | `plan_type`, `billing_period`, `price`, `currency`, `features_json`, `valid_from`, `valid_to` |

> **Note**: There is **no `devices` table** in PostgreSQL. Device dimension is a static factory-aligned master in Gold.

#### Bronze Extraction (`scripts/storage/bronze/postgres_to_bronze.py`)
- **Mode**: Batch, full snapshot per table
- **Read**: `spark.read.jdbc()` with PostgreSQL JDBC URL and connection properties
- **UUID Handling**: `user_id`, `subscription_id`, `payment_id` cast to string
- **Write Mode**: `mode("overwrite")` per ingestion_date partition
- **Path**: `builder.bronze_partitioned(SourceSystem.POSTGRES, today, table)` → `s3a://...bronze/postgres/ingestion_date=YYYY-MM-DD/{table}/`
- **Tables**: `users`, `subscription`, `payments`, `plan_pricing`

#### Silver Transformation (`scripts/storage/silver/transforms/postgres.py`)

**Pure transformation functions** (no I/O, no side effects), each returning a DataFrame conforming to an explicit `StructType` schema contract:

| Function | Input | Output Schema | Key Business Rules |
|----------|-------|---------------|-------------------|
| `transform_users()` | Bronze users | `USERS_SILVER_SCHEMA` (12 fields) | Trim email; flag missing email; flag `country=="XXX"`; flag `last_login < created_at`; flag `account_status=="INVALID_STATUS"`; derive `created_date`, `last_login_date` |
| `transform_subscriptions()` | Bronze subscription | `SUBSCRIPTIONS_SILVER_SCHEMA` (14 fields) | Flag `end_date < start_date`; flag `plan_type=="INVALID_PLAN"`; derive `start_date_day`, `end_date_day`, `nominal_duration_days`, `is_truncated` |
| `transform_payments()` | Bronze payments | `PAYMENTS_SILVER_SCHEMA` (15 fields) | Cast `amount` to `decimal(10,2)`; normalize `currency` to upper; map `payment_status` "success"→"succeeded"; flag invalid status/reason; flag `attempt_no` out of [1,3]; flag negative amount |

#### Silver Write (`scripts/storage/silver/jobs/postgres_silver.py`)
- **Mode**: `mode("overwrite")` per ingestion_date partition
- **Path**: `builder.silver_partitioned(Layer.SILVER, SourceSystem.POSTGRES, table, ingestion_date)`

---

### 2.2 MongoDB (Event Store)

**Source System**: `mongo:7` (Docker), database: `platform_db`, collection: `videos`

| Collection | Business Key | Key Fields |
|------------|-------------|------------|
| `videos` | `video_id` | `video_id`, `match_id`, `content_type`, `status`, `title`, `description`, `duration_sec`, `competition` (struct), `engagement_stats` (struct), `temporal` (struct), `tags` (array) |

#### Bronze Extraction (`scripts/storage/bronze/mongo_to_bronze.py`)
- **Mode**: Batch, full snapshot daily
- **Read**: `spark.read.format("mongodb")` with connection URI `mongodb://{DBM_HOST}:{DBM_PORT}`, database `platform_db`, collection `videos`
- **UUID Handling**: `_id`, `video_id`, `user_id` cast to string
- **Write Mode**: `mode("overwrite")` per ingestion_date partition
- **Path**: `builder.bronze_partitioned(SourceSystem.MONGO, today, "videos")`

#### Silver Transformation (`scripts/storage/silver/transforms/mongo.py`)
- **Function**: `transform_videos()` → `VIDEOS_SILVER_SCHEMA` (42 fields)
- **Flattening**: `competition.id` → `competition_id`; `engagement_stats.views` → `stats_views`; `engagement_stats.likes` → `stats_likes`
- **Content Type Mapping**: Legacy vocab (`vod`→`replay`, `clip`→`highlight`) via `CONTENT_TYPE_MAP`
- **17 Data Quality Flags** (`flag_*`):
  - `flag_invalid_views_likes`, `flag_missing_live_match`, `flag_invalid_content_type`, `flag_invalid_status`, `flag_invalid_competition`, `flag_likes_gt_views`, `flag_invalid_duration`, `flag_missing_title`, `flag_missing_description`, `flag_missing_live_temporal`, `flag_invalid_live_temporal_order`, `flag_kickoff_live_misalignment`, `flag_created_after_live_start`, `flag_last_updated_before_created`, `flag_status_contradiction`, `flag_status_contradiction_live`, `flag_empty_tags`, `flag_empty_competition_struct`
- **Derived Fields**: `created_date`, `last_updated_date`, `kickoff_date`, `live_start_date`, `live_end_date`, `duration_min`
- **Metadata**: `silver_processed_at` (current_timestamp), `batch_id`

#### Silver Write
- **Mode**: `mode("overwrite")` per ingestion_date partition
- **Path**: `builder.silver_partitioned(Layer.SILVER, SourceSystem.MONGO, "videos", ingestion_date)`

---

### 2.3 Kafka (Video Event Stream)

**Source System**: Kafka on **Aiven Cloud** (SSL), topic: `video_interactions`

| Topic | Key | Value Schema |
|-------|-----|-------------|
| `video_interactions` | (string) | `event_id`, `event_timestamp`, `user_id`, `video_id`, `interaction_type`, `watch_time_sec`, `device_type` |

#### Bronze Extraction (`scripts/storage/bronze/kafka_to_bronze.py`)
- **Mode**: Structured Streaming (`spark.readStream.format("kafka")`)
- **SSL Config**: `kafka.security.protocol=SSL`, PEM truststore/keystore from cert files
- **Starting Offsets**: `earliest`
- **Trigger**: `processingTime="10 seconds"`
- **Write Mode**: `outputMode("append")`, streaming sink to Parquet
- **Path**: `builder.bronze_kafka_streaming(ingestion_date=today)`
- **Checkpoint**: `builder.bronze_kafka_checkpoint()`
- **JSON Schema**: `event_id` (string), `event_timestamp` (string), `user_id` (string), `video_id` (string), `interaction_type` (string), `watch_time_sec` (int), `device_type` (string)

#### Silver Transformation (`scripts/storage/silver/transforms/kafka.py`)
- **Function**: `transform_events()` → `EVENTS_SILVER_SCHEMA` (22 fields)
- **Timestamp Parsing**: `to_timestamp()` with two format patterns; invalid → NULL + flag
- **Normalization**: `interaction_type` (trim+lower), `device_type` (trim+lower + legacy map)
- **13 Data Quality Flags** (`dq_*`):
  - `dq_missing_user_id`, `dq_missing_video_id`, `dq_missing_watch_time`, `dq_missing_watch_time_play_complete`, `dq_unexpected_watch_time`, `dq_invalid_watch_time`, `dq_watch_time_negative_or_zero`, `dq_watch_time_exceeds_duration`, `dq_invalid_interaction`, `dq_invalid_device`, `dq_invalid_timestamp`, `dq_timestamp_pre_simulation`, `dq_timestamp_post_simulation`
- **Derived Fields**: `event_date`, `event_hour`
- **Metadata**: `ingestion_date` (current_date), `batch_id`

#### Silver Write
- **Mode**: `mode("overwrite")` (flat table, no partitioning)
- **Path**: `builder.silver_base(SourceSystem.KAFKA)` / `ingestion_date={date}`

---

## 3. Medallion Storage & Gold Star Schema Design

### 3.1 Storage Layout

| Layer | Storage | Format | Write Mode | Partitioning |
|-------|---------|--------|------------|--------------|
| **Bronze** | MinIO `s3a://...bronze/` | Parquet | `overwrite` per ingestion_date | `ingestion_date=YYYY-MM-DD` |
| **Silver** | MinIO `s3a://...silver/` | Parquet | `overwrite` per ingestion_date | `ingestion_date=YYYY-MM-DD` |
| **Gold** | MinIO `s3a://...gold/` | Parquet | `overwrite` (dims & daily aggregates) / `append` (atomic facts) | `date_sk` / `start_date_day` / `payment_date_day` |

### 3.2 Surrogate Key Strategy

All Gold surrogate keys (`*_sk`) use **`row_number()` over a deterministic `Window.orderBy()`** — not hashes, not `-1` unknown keys:

| Table | Surrogate Key | Generation Method | Order |
|-------|--------------|-------------------|-------|
| `dim_date` | `date_sk` | `date_format(date, "yyyyMMdd").cast("int")` | Calendar order |
| `dim_user` | `user_sk` | `row_number().over(Window.orderBy("user_id"))` | user_id alphabetical |
| `dim_device` | `device_sk` | `row_number().over(Window.orderBy("device_type"))` | device_type alphabetical |
| `dim_plan_pricing` | `plan_pricing_sk` | `row_number().over(Window.orderBy("plan_type", "billing_period"))` | plan_type, billing_period |
| `dim_match` | `match_sk` | `row_number().over(Window.orderBy("match_id"))` | match_id alphabetical |
| `dim_video` | `video_sk` | `row_number().over(Window.orderBy("video_id"))` | video_id alphabetical |
| `fact_event` | `event_sk` | `row_number().over(Window.orderBy("event_id")).cast("long")` | event_id |
| `fact_subscription` | `subscription_sk` | `row_number().over(Window.orderBy("subscription_id"))` | subscription_id |
| `fact_payment` | `payment_sk` | `row_number().over(Window.orderBy("payment_id"))` | payment_id |

### 3.3 Foreign Key Behavior

Facts join to dimensions via **`LEFT JOIN`**. Unmatched keys remain **`NULL`** (not `-1`, not synthetic unknown keys):

| FK Relationship | Null-FK Count (observed) | Root Cause | Guardrail |
|-----------------|-------------------------|------------|-----------|
| `fact_subscription → dim_plan_pricing` | 246 | `INVALID_PLAN` records (~3.5% anomaly rate) have no matching pricing tier | `price_mismatch_flag_rate ≤ 5%` |
| `fact_event → dim_user` | 194 | Users failing critical DQ flags dropped from `dim_user`; events keep `user_sk = NULL` | `user_sk_mapping_rate ≥ 95%` |
| `fact_event → dim_video` | 156 | Videos failing DQ flags dropped from `dim_video`; events keep `video_sk = NULL` | `video_sk_mapping_rate ≥ 90%` |

### 3.4 Entity Quality Gates (Gold Layer)

Each dimension applies an **Entity Quality Gate** before surrogate key assignment — rows failing any critical DQ flag are **dropped** from the dimension (but retained in Silver):

| Dimension | Gate Function | Critical Flags | Action |
|-----------|--------------|----------------|--------|
| `dim_user` | `apply_entity_quality_gate()` | `is_missing_email`, `is_invalid_country`, `is_last_login_before_created`, `is_invalid_account_status` | Drop failing rows |
| `dim_video` | `apply_video_quality_gate()` | 14 `flag_*` columns (content_type, status, competition, duration, temporal, etc.) | Drop failing rows |
| `dim_match` | (inherited from dim_video source) | — | Distinct match_id from clean videos |
| `fact_event` | `apply_event_quality_gate()` | 12 `dq_*` columns | Drop failing rows |

**SCD Type**: All dimensions are **SCD Type 1** (overwrite, latest snapshot wins). No `-1` unknown key convention.

---

## 4. Gold Star Schema — 11 Tables (6 Dimensions + 5 Facts)

### 4.1 ER Diagram

```mermaid
erDiagram
    DIM_DATE ||--o{ FACT_EVENT : date_sk
    DIM_DATE ||--o{ FACT_USER_DAILY : date_sk
    DIM_DATE ||--o{ FACT_VIDEO_ENGAGEMENT : date_sk

    DIM_USER ||--o{ FACT_EVENT : user_sk
    DIM_USER ||--o{ FACT_SUBSCRIPTION : user_sk
    DIM_USER ||--o{ FACT_PAYMENT : user_sk
    DIM_USER ||--o{ FACT_USER_DAILY : user_sk

    DIM_DEVICE ||--o{ FACT_EVENT : device_sk

    DIM_VIDEO ||--o{ FACT_EVENT : video_sk
    DIM_VIDEO ||--o{ FACT_VIDEO_ENGAGEMENT : video_sk

    DIM_MATCH ||--o{ DIM_VIDEO : match_sk

    DIM_PLAN_PRICING ||--o{ FACT_SUBSCRIPTION : plan_pricing_sk
    DIM_PLAN_PRICING ||--o{ FACT_PAYMENT : plan_pricing_sk

    FACT_SUBSCRIPTION ||--o{ FACT_PAYMENT : subscription_sk

    DIM_DATE {
        int date_sk PK "YYYYMMDD"
        date date
        int year
        int year_month "YYYYMM"
        string year_quarter "2026-Q1"
        int quarter
        string quarter_name
        int month
        string month_name
        string month_short
        int week_of_year
        int week_of_month
        int year_week
        int day_of_month
        int day_of_year
        int day_of_week "1=Mon..7=Sun"
        string day_name
        string day_short
        boolean is_weekend
        boolean is_month_start
        boolean is_month_end
        boolean is_quarter_start
        boolean is_quarter_end
        boolean is_year_start
        boolean is_year_end
    }

    DIM_USER {
        int user_sk PK
        string user_id UK
        string email
        string country
        timestamp created_at
        timestamp last_login
        string account_status
        date created_date
        date last_login_date
        timestamp gold_processed_at
        string batch_id
    }

    DIM_DEVICE {
        int device_sk PK
        string device_type UK "mobile/tv/web"
        string device_label
        string device_category
        int is_active "1=active"
    }

    DIM_PLAN_PRICING {
        int plan_pricing_sk PK
        string plan_type UK "free/premium"
        string billing_period UK "monthly/quarterly/annual"
        decimal price
        string currency
        string features_json
        string valid_from
        string valid_to "NULL=current"
    }

    DIM_MATCH {
        int match_sk PK
        string match_id UK
        string competition_id
        string competition "RSL/Kings_Cup"
        timestamp kickoff_at
        date kickoff_date
        int kickoff_hour
        boolean is_derby "always false"
        boolean is_playoff "always false"
        timestamp gold_processed_at
        string batch_id
    }

    DIM_VIDEO {
        int video_sk PK
        string video_id UK
        int match_sk FK "NULL"
        string content_type
        string status
        string title
        string description
        int duration_sec
        int duration_min
        int latent_popularity
        timestamp live_start_at
        timestamp live_end_at
        timestamp kickoff_at
        timestamp created_at
        timestamp last_updated
        date created_date
        date kickoff_date
        date live_start_date
        date live_end_date
        array tags
        string competition_id
        timestamp gold_processed_at
        string batch_id
    }

    FACT_EVENT {
        long event_sk PK
        int user_sk FK "NULL"
        int video_sk FK "NULL"
        int device_sk FK "NULL"
        int date_sk FK
        string event_id UK
        string user_id
        string video_id
        string interaction_type "play/pause/complete/like"
        int watch_time_sec
        string device_type
        timestamp event_timestamp
        date event_date
        int event_hour
        timestamp gold_processed_at
        string batch_id
    }

    FACT_SUBSCRIPTION {
        int subscription_sk PK
        int user_sk FK
        int plan_pricing_sk FK "NULL"
        string subscription_id UK
        string user_id
        string plan_type
        string billing_period
        timestamp start_date
        timestamp end_date
        boolean is_active
        boolean auto_renew
        date start_date_day
        date end_date_day
        int nominal_duration_days
        decimal mrr_usd
        decimal arr_usd
        decimal price_usd
        boolean is_truncated
        boolean price_mismatch_flag
        timestamp gold_processed_at
        string batch_id
    }

    FACT_PAYMENT {
        int payment_sk PK
        int user_sk FK
        int subscription_sk FK "NULL"
        int plan_pricing_sk FK "NULL"
        string payment_id UK
        string subscription_id
        string user_id
        decimal amount
        string currency
        timestamp payment_date
        string payment_status
        int attempt_no
        string billing_reason
        date payment_date_day
        decimal expected_amount_usd
        boolean amount_mismatch_flag
        decimal mismatch_pct
        timestamp gold_processed_at
        string batch_id
    }

    FACT_USER_DAILY {
        int user_sk FK
        int date_sk FK
        string user_id
        date event_date
        long total_events
        long total_watch_time_sec
        long videos_viewed
        int distinct_interaction_types
        long plays
        long completes
        long likes
        long pauses
        boolean is_active_day
        boolean is_watch_day
        boolean is_complete_day
        boolean is_like_day
        timestamp gold_processed_at
        string batch_id
    }

    FACT_VIDEO_ENGAGEMENT {
        int video_sk FK
        int date_sk FK
        string video_id
        date event_date
        long views "count of play"
        long completes "count of complete"
        long likes "count of like"
        long pauses "count of pause"
        long total_watch_time_sec
        long unique_viewers "distinct user_sk"
        long unique_sessions
        decimal completion_rate "completes/views"
        decimal like_rate "likes/views"
        decimal avg_watch_time_sec
        timestamp gold_processed_at
        string batch_id
    }
```

### 4.2 Table Descriptions

| Table | Grain | Source(s) | Partition By | Write Mode |
|-------|-------|-----------|--------------|------------|
| `dim_date` | One row per calendar day | Generated (2025-01-01 to 2027-12-31) | None | `overwrite` |
| `dim_user` | One row per user | Silver `users` (PostgreSQL) | None | `overwrite` |
| `dim_device` | One row per device type (mobile/tv/web) | Static factory master | None | `overwrite` |
| `dim_plan_pricing` | One row per plan/billing combo | Hardcoded authoritative matrix (5 rows) | None | `overwrite` |
| `dim_match` | One row per match | Silver `videos` (MongoDB, distinct match_id) | None | `overwrite` |
| `dim_video` | One row per video | Silver `videos` + `dim_match` (LEFT JOIN for match_sk) | None | `overwrite` |
| `fact_event` | One row per interaction event | Silver `events` (Kafka) + all dims | `date_sk` | `append` |
| `fact_subscription` | One row per subscription | Silver `subscriptions` + `payments` + dims | `start_date_day` | `append` |
| `fact_payment` | One row per payment attempt | Silver `payments` + `fact_subscription` + dims | `payment_date_day` | `append` |
| `fact_user_daily` | One row per user per day | Aggregated from `fact_event` | `date_sk` | `overwrite` |
| `fact_video_engagement` | One row per video per day | Aggregated from `fact_event` | `date_sk` | `overwrite` |

### 4.3 Build Order (Dependencies)

1. `dim_date` (no dependencies)
2. `dim_user` (Silver users)
3. `dim_device` (static master)
4. `dim_plan_pricing` (hardcoded matrix)
5. `dim_match` (Silver videos)
6. `dim_video` (Silver videos + dim_match)
7. `fact_event` (Silver events + dim_user, dim_video, dim_device, dim_date)
8. `fact_subscription` (Silver subscriptions + payments + dim_user + dim_plan_pricing)
9. `fact_payment` (Silver payments + dim_user + fact_subscription + dim_plan_pricing)
10. `fact_user_daily` (fact_event)
11. `fact_video_engagement` (fact_event)

---

## 5. Data Quality & Validation Architecture

### 5.1 Multi-Layer Validation Framework

| Layer | Mechanism | Scope |
|-------|-----------|-------|
| **Simulation** | 4 Progressive Quality Gates (I–IV) | Data generation integrity |
| **Bronze** | Schema conformance on write | Raw landing validity |
| **Silver** | DQ flag columns (`is_*`, `flag_*`, `dq_*`) | Row-level data quality annotation |
| **Gold** | Entity Quality Gates (drop failing rows from dims) | Dimension cleanliness |
| **Serving** | DuckDB FK integrity checks (dk.ipynb) | Referential completeness |
| **Gold Validation** | 93 automated checks, 3 suites | Final Gold layer acceptance |

### 5.2 Silver DQ Flag Taxonomy

**PostgreSQL Users** (`is_*` flags):
- `is_missing_email`, `is_invalid_country`, `is_last_login_before_created`, `is_invalid_account_status`

**PostgreSQL Subscriptions** (`is_*` flags):
- `is_end_date_before_start_date`, `is_invalid_plan_type`

**PostgreSQL Payments** (`is_*` flags):
- `is_invalid_payment_status`, `is_invalid_billing_reason`, `is_attempt_no_out_of_bounds`, `is_negative_amount`

**MongoDB Videos** (`flag_*`, 17 columns):
- `flag_invalid_views_likes`, `flag_missing_live_match`, `flag_invalid_content_type`, `flag_invalid_status`, `flag_invalid_competition`, `flag_likes_gt_views`, `flag_invalid_duration`, `flag_missing_title`, `flag_missing_description`, `flag_missing_live_temporal`, `flag_invalid_live_temporal_order`, `flag_kickoff_live_misalignment`, `flag_created_after_live_start`, `flag_last_updated_before_created`, `flag_status_contradiction`, `flag_status_contradiction_live`, `flag_empty_tags`, `flag_empty_competition_struct`

**Kafka Events** (`dq_*`, 13 columns):
- `dq_missing_user_id`, `dq_missing_video_id`, `dq_missing_watch_time`, `dq_missing_watch_time_play_complete`, `dq_unexpected_watch_time`, `dq_invalid_watch_time`, `dq_watch_time_negative_or_zero`, `dq_watch_time_exceeds_duration`, `dq_invalid_interaction`, `dq_invalid_device`, `dq_invalid_timestamp`, `dq_timestamp_pre_simulation`, `dq_timestamp_post_simulation`

### 5.3 Gold Validation Suite (93 Checks)

Run from Spark/Jupyter Docker container:
```bash
python3 -m scripts.storage.gold.validation.run_validation --suite all --verbose
python3 -m scripts.storage.gold.validation.run_validation --suite schema --fail-fast
python3 -m scripts.storage.gold.validation.run_validation --suite keys
python3 -m scripts.storage.gold.validation.run_validation --suite business
```

| Suite | Checks | Coverage | CLI Flag |
|-------|--------|----------|----------|
| Schema & Row Counts | 22 | 11 tables × (existence + row_count > 0 + schema conformance) | `--suite schema` |
| PK Uniqueness & FK Integrity | 25 | 11 Primary Keys + 14 Foreign Key relationships | `--suite keys` |
| Business Rules | 46 | Revenue consistency, payment validation, event quality, engagement reconciliation, user daily rollup, date partition alignment, device/video consistency | `--suite business` |
| **Total** | **93** | All Gold tables, all domains | `--suite all` |

Each check returns a `ValidationResult` with `check_name`, `passed`, `message`, and optional `details`/`violation_count`. Master suite exits non-zero on any failure.

### 5.4 DuckDB Serving Layer (`scripts/analytics_zone/dk.ipynb`)

- **Connection**: `duckdb.connect("/home/jovyan/work/analytics.duckdb")`
- **S3/MinIO Config**: `httpfs` extension, endpoint `minio:9000`, access key `minio`, secret `minio123`, SSL disabled, path style
- **Load Pattern**: `CREATE OR REPLACE TABLE {table_name} AS SELECT * FROM read_parquet('s3a://end-to-end-streaming-data-platform-gold/{table_name}/**/*.parquet', hive_partitioning=true)`
- **Tables Loaded** (11): `dim_date`, `dim_device`, `dim_match`, `dim_plan_pricing`, `dim_user`, `dim_video`, `fact_event`, `fact_payment`, `fact_subscription`, `fact_user_daily`, `fact_video_engagement`
- **FK Integrity Checks** (observed orphans):
  - `fact_event → dim_user`: 194 orphans (within `user_sk_mapping_rate ≥ 95%` guardrail)
  - `fact_event → dim_video`: 156 orphans (within `video_sk_mapping_rate ≥ 90%` guardrail)
  - `fact_subscription → dim_plan_pricing`: 246 orphans (within `price_mismatch_flag_rate ≤ 5%` guardrail)
  - All other FKs: 0 orphans
- **Row Counts** (representative run): `dim_user` 9,737; `dim_plan_pricing` 5; `dim_device` 3; `dim_date` 1,095; `dim_match` 3,335; `dim_video` 9,362; `fact_subscription` 11,198; `fact_payment` 6,496; `fact_event` 7,318; `fact_video_engagement` 4,233; `fact_user_daily` 4,700

---

## 6. Infrastructure (docker-compose.yml)

| Service | Image | Ports | Role |
|---------|-------|-------|------|
| `mongo` | `mongo:7` | 27017 | MongoDB document store |
| `postgres` | `postgres:16` | 5432 | PostgreSQL operational DB |
| `minio` | `minio/minio:RELEASE.2025-04-22T22-12-26Z` | 9000, 9001 | S3-compatible object storage (Bronze/Silver/Gold) |
| `spark-master` | Docker build (`spark-base`) | 8080, 7077 | Spark master |
| `spark-worker` | Docker build (`spark-base`) | 8081 | Spark worker (2 cores, 2GB) |
| `jupyter` | Docker build (`jupyter`) | 8888 | Jupyter Lab (Silver/Gold jobs, DuckDB notebook) |

> Kafka runs on **Aiven Cloud** (not in docker-compose); SSL certificates required (`ca.pem`, `service.cert`, `service.key`).

---

## 7. Simulation Engine (Deterministic, Seed=42)

- **Entry point**: `scripts/simulation/run_simulation.py` (runs on Host/Windows)
- **Architecture**: 8 phases, 4 progressive quality gates (Gates I–IV)
- **RNG**: Single `RandomProvider(seed=42)` shared across all modules → bit-for-bit replay (R19)
- **Anomaly Model**: 3.5% flat target rate per stream (PostgreSQL, MongoDB, Kafka), volume-weighted blending
- **Domains**: PostgreSQL (users, subscriptions, payments), MongoDB (videos), Kafka (video_interactions events)
- **Competitions**: `RSL`, `Kings_Cup`
- **CLI** (Host/Windows):
  ```bash
  py -m scripts.simulation.run_simulation --dry-run
  py -m scripts.simulation.run_simulation --users 10000 --videos 10000 --events 100000
  ```

---

## 8. Test Suite

- **Location**: `tests/simulator/` (8 files, 30 tests, 30/30 passing)
- **Runner** (Host/Windows): `py -m pytest tests/simulator/ -v`
- **Key test files**: `test_deterministic.py`, `test_anomaly_rates.py`, `test_invariants.py`, `test_schema_hardening.py`, `test_pristine_objects.py`

---

## 9. End-to-End Data Lineage (Simulation-to-BI)

### 9.1 Entity & Table Lineage (`Simulation → Source → Bronze → Silver → Gold → DuckDB`)

**Simulation Source Classes** (`scripts/simulation/`):

| Simulation Factory Class | Source System | Source Table/Collection | Simulation Output Entity |
|--------------------------|---------------|-------------------------|--------------------------|
| `UserFactory` | PostgreSQL | `users` | `User` |
| `SubscriptionFactory` | PostgreSQL | `subscription` | `Subscription` |
| `PaymentFactory` | PostgreSQL | `payments` | `Payment` |
| `MatchFactory` | PostgreSQL + MongoDB | (no Postgres table) → drives `videos` | `Match` |
| `VideoFactory` | MongoDB | `videos` | `Video` |
| `InteractionFactory` | Kafka | `video_interactions` | `Interaction` |
| `AnomalyCoordinator` | All sources | All tables | Anomaly injection orchestration (3.5% target rate) |
| `TemporalRegistry` | All sources | All tables | Temporal consistency / timestamp alignment |

**Bronze Layer** (`scripts/storage/bronze/`):

| Stage | Script | Read From | Write Mode | Path | Tables/Partitions |
|-------|--------|-----------|------------|------|-------------------|
| Postgres → Bronze | `postgres_to_bronze.py` | PostgreSQL JDBC (`users`, `subscription`, `payments`, `plan_pricing`) | `overwrite` per `ingestion_date` | `s3a://.../bronze/postgres/ingestion_date=YYYY-MM-DD/{table}/` | `bronze.postgres_users`, `bronze.postgres_subscription`, `bronze.postgres_payments`, `bronze.postgres_plan_pricing` |
| MongoDB → Bronze | `mongo_to_bronze.py` | MongoDB `platform_db.videos` | `overwrite` per `ingestion_date` | `s3a://.../bronze/mongo/ingestion_date=YYYY-MM-DD/videos/` | `bronze.mongo_videos` |
| Kafka → Bronze | `kafka_to_bronze.py` | Aiven Cloud Kafka `video_interactions` (SSL) | `append` streaming sink | `s3a://.../bronze/kafka/ingestion_date=YYYY-MM-DD/` | `bronze.kafka_events` |

**Silver Layer** (`scripts/storage/silver/transforms/`):

| Stage | Script | Read From | Write Mode | Path | Output Tables |
|-------|--------|-----------|------------|------|---------------|
| Postgres → Silver | `postgres.py` | Bronze Postgres Parquet | `overwrite` per `ingestion_date` | `s3a://.../silver/postgres/{table}/` | `silver.postgres_users`, `silver.postgres_subscriptions`, `silver.postgres_payments` |
| MongoDB → Silver | `mongo.py` | Bronze Mongo Parquet | `overwrite` per `ingestion_date` | `s3a://.../silver/mongo/videos/` | `silver.mongo_videos` |
| Kafka → Silver | `kafka.py` | Bronze Kafka Parquet | `overwrite` (flat) | `s3a://.../silver/kafka/events/` | `silver.kafka_events` |

**Gold Layer** (`scripts/storage/gold/`):

| Stage | Script | Read From | Write Mode | Path | Output Tables |
|-------|--------|-----------|------------|------|---------------|
| Dimensions | `dim_date.py`, `dim_user.py`, `dim_device.py`, `dim_plan_pricing.py`, `dim_match.py`, `dim_video.py` | Silver tables | `overwrite` | `s3a://.../gold/{table}/` | `dim_date`, `dim_user`, `dim_device`, `dim_plan_pricing`, `dim_match`, `dim_video` |
| Facts | `fact_event.py`, `fact_subscription.py`, `fact_payment.py`, `fact_user_daily.py`, `fact_video_engagement.py` | Silver + Gold dims | `append` (atomic), `overwrite` (daily) | `s3a://.../gold/{table}/` | `fact_event`, `fact_subscription`, `fact_payment`, `fact_user_daily`, `fact_video_engagement` |

**Serving Layer** (`scripts/analytics_zone/dk.ipynb`):

| Stage | Component | Read From | Write To |
|-------|-----------|-----------|----------|
| DuckDB Materialization | `dk.ipynb` | Gold Parquet on MinIO (`read_parquet(..., hive_partitioning=true)`) | `analytics.duckdb` (11 tables) |
| Power BI | `sports_Analytics.pbix` | `analytics.duckdb` | Dashboard KPIs |

**Complete End-to-End Flow**:

```
UserFactory → PostgreSQL users → bronze.postgres_users → silver.postgres_users → dim_user → DuckDB dim_user → Power BI
SubscriptionFactory → PostgreSQL subscription → bronze.postgres_subscription → silver.postgres_subscriptions → dim_plan_pricing, fact_subscription → DuckDB → Power BI
PaymentFactory → PostgreSQL payments → bronze.postgres_payments → silver.postgres_payments → fact_payment → DuckDB → Power BI
MatchFactory → (drives VideoFactory) → (no direct Postgres table) → dim_match → DuckDB dim_match → Power BI
VideoFactory → MongoDB videos → bronze.mongo_videos → silver.mongo_videos → dim_video → DuckDB dim_video → Power BI
InteractionFactory → Kafka video_interactions → bronze.kafka_events → silver.kafka_events → fact_event, fact_user_daily, fact_video_engagement → DuckDB → Power BI
AnomalyCoordinator → injects anomalies into all source entities → propagated through all layers → visible as DQ flags and mismatch flags
TemporalRegistry → aligns all timestamps across sources → consistent event_date / date_sk across Gold
```

---

### 9.2 Source-to-Target Column Lineage (`Raw Source → Silver Transform → Gold Star Schema`)

**Internal metadata/DQ flags excluded** (e.g., `_ingestion_ts`, `_batch_id`, `_dq_flag`, `is_*`, `flag_*`, `dq_*`, `gold_processed_at`).

#### Source 1: PostgreSQL `users` → Silver `users` → Gold `dim_user`

| Raw Source Column (`users`) | Silver Column | Silver Transform Logic | Gold Column (`dim_user`) | Gold Derivation |
|-----------------------------|---------------|------------------------|--------------------------|-----------------|
| `user_id` | `user_id` | Cast UUID → String | `user_id` | UK, passed through |
| `user_id` | (used for PK gen) | — | `user_sk` | `row_number()` over `Window.orderBy("user_id")` |
| `email` | `email` | Trim whitespace | `email` | Passed through |
| `country` | `country` | — | `country` | Passed through |
| `created_at` | `created_at` | — | `created_at` | Passed through |
| `created_at` | `created_date` | Date portion extracted | `created_date` | Date cast |
| `last_login` | `last_login` | — | `last_login` | Passed through |
| `last_login` | `last_login_date` | Date portion extracted | `last_login_date` | Date cast |
| `account_status` | `account_status` | — | `account_status` | Passed through |
| — | `gold_processed_at` | `current_timestamp()` | `gold_processed_at` | Metadata |
| — | `batch_id` | `yyyyMMdd_HHmmss` + `_gold_user` | `batch_id` | Metadata |

#### Source 2: PostgreSQL `subscription` → Silver `subscriptions` → Gold `dim_plan_pricing` + `fact_subscription`

| Raw Source Column (`subscription`) | Silver Column | Silver Transform Logic | Gold Column | Gold Table | Gold Derivation |
|-----------------------------------|---------------|------------------------|-------------|------------|-----------------|
| `subscription_id` | `subscription_id` | Cast UUID → String | `subscription_id` | `fact_subscription` | UK |
| `subscription_id` | (used for PK gen) | — | `subscription_sk` | `fact_subscription` | `row_number()` over `Window.orderBy("subscription_id")` |
| `user_id` | `user_id` | Cast UUID → String | `user_id` | `fact_subscription` | Passed through |
| `user_id` | (FK to dim_user) | Lookup `dim_user.user_sk` | `user_sk` | `fact_subscription` | LEFT JOIN to `dim_user` |
| `plan_type` | `plan_type` | — | `plan_type` | `fact_subscription` | Passed through |
| `plan_type` | (lookup) | Match to `dim_plan_pricing.plan_type` | `plan_pricing_sk` | `fact_subscription` | LEFT JOIN to `dim_plan_pricing` |
| `start_date` | `start_date` | — | `start_date` | `fact_subscription` | Passed through |
| `start_date` | `start_date_day` | Date portion extracted | `start_date_day` | `fact_subscription` | Partition column |
| `end_date` | `end_date` | — | `end_date` | `fact_subscription` | Passed through |
| `end_date` | `end_date_day` | Date portion extracted | `end_date_day` | `fact_subscription` | Date cast |
| `is_active` | `is_active` | — | `is_active` | `fact_subscription` | Passed through |
| `auto_renew` | `auto_renew` | — | `auto_renew` | `fact_subscription` | Passed through |
| — | `nominal_duration_days` | Derived from plan/billing logic | `nominal_duration_days` | `fact_subscription` | Calculation |
| — | `mrr_usd` | `price_usd / (nominal_duration_days / 30)` | `mrr_usd` | `fact_subscription` | Calculation |
| — | `arr_usd` | `mrr_usd * 12` | `arr_usd` | `fact_subscription` | Calculation |
| — | `price_usd` | From `dim_plan_pricing.price` | `price_usd` | `fact_subscription` | Lookup |
| — | `is_truncated` | `end_date < start_date + nominal_duration_days` | `is_truncated` | `fact_subscription` | Calculation |
| — | `price_mismatch_flag` | `price_usd IS NULL` | `price_mismatch_flag` | `fact_subscription` | Integrity check |
| — | `gold_processed_at` | `current_timestamp()` | `gold_processed_at` | `fact_subscription` | Metadata |
| — | `batch_id` | `yyyyMMdd_HHmmss` + `_gold_fact_sub` | `batch_id` | `fact_subscription` | Metadata |

**Plan Pricing Source**: `dim_plan_pricing` is sourced from a **hardcoded authoritative pricing matrix** (not directly from `plan_pricing` table in this pipeline version):

| Matrix Row | `plan_type` | `billing_period` | `price` | `currency` | `valid_from` | `valid_to` |
|------------|-------------|------------------|---------|------------|--------------|------------|
| 1 | `free` | `monthly` | 0.00 | USD | 2025-01-01 | NULL |
| 2 | `free` | `quarterly` | 0.00 | USD | 2025-01-01 | NULL |
| 3 | `premium` | `monthly` | 9.99 | USD | 2025-01-01 | NULL |
| 4 | `premium` | `quarterly` | 14.99 | USD | 2025-01-01 | NULL |
| 5 | `premium` | `annual` | 29.99 | USD | 2025-01-01 | NULL |

Gold `dim_plan_pricing` columns: `plan_pricing_sk` (PK, row_number), `plan_type` (UK), `billing_period` (UK), `price`, `currency`, `features_json`, `valid_from`, `valid_to`, `gold_processed_at`, `batch_id`.

#### Source 3: PostgreSQL `payments` → Silver `payments` → Gold `fact_payment`

| Raw Source Column (`payments`) | Silver Column | Silver Transform Logic | Gold Column (`fact_payment`) | Gold Derivation |
|-------------------------------|---------------|------------------------|------------------------------|-----------------|
| `payment_id` | `payment_id` | Cast UUID → String | `payment_id` | UK |
| `payment_id` | (used for PK gen) | — | `payment_sk` | `row_number()` over `Window.orderBy("payment_id")` |
| `subscription_id` | `subscription_id` | Cast UUID → String | `subscription_id` | Passed through |
| `subscription_id` | (FK to fact_subscription) | Lookup `fact_subscription.subscription_sk` | `subscription_sk` | LEFT JOIN to `fact_subscription` |
| `user_id` | `user_id` | Cast UUID → String | `user_id` | Passed through |
| `user_id` | (FK to dim_user) | Lookup `dim_user.user_sk` | `user_sk` | LEFT JOIN to `dim_user` |
| `amount` | `amount` | Cast to `decimal(10,2)` | `amount` | Passed through |
| `currency` | `currency` | Normalize to upper | `currency` | Passed through |
| `payment_date` | `payment_date` | — | `payment_date` | Passed through |
| `payment_date` | `payment_date_day` | Date portion extracted | `payment_date_day` | Partition column |
| `payment_status` | `payment_status` | Map "success" → "succeeded" | `payment_status` | Normalized |
| `attempt_no` | `attempt_no` | — | `attempt_no` | Passed through |
| `billing_reason` | `billing_reason` | — | `billing_reason` | Passed through |
| — | `expected_amount_usd` | From `dim_plan_pricing.price` via subscription lookup | `expected_amount_usd` | Lookup |
| — | `amount_mismatch_flag` | `abs(amount_usd - expected_amount_usd) > 0.01` | `amount_mismatch_flag` | Calculation |
| — | `mismatch_pct` | `abs(amount_usd - expected_amount_usd) / expected_amount_usd * 100` | `mismatch_pct` | Calculation |
| — | `plan_pricing_sk` | From subscription's plan pricing lookup | `plan_pricing_sk` | LEFT JOIN to `dim_plan_pricing` |
| — | `gold_processed_at` | `current_timestamp()` | `gold_processed_at` | Metadata |
| — | `batch_id` | `yyyyMMdd_HHmmss` + `_gold_fact_pay` | `batch_id` | Metadata |

#### Source 4: MongoDB `videos` → Silver `videos` → Gold `dim_match` + `dim_video`

**Silver Flattening** (struct fields promoted to top-level):
- `competition.id` → `competition_id`
- `engagement_stats.views` → `stats_views`
- `engagement_stats.likes` → `stats_likes`

**Content Type Mapping** (`CONTENT_TYPE_MAP`): `vod` → `replay`, `clip` → `highlight`

| Raw Source Column (`videos`) | Silver Column | Silver Transform Logic | Gold Column | Gold Table | Gold Derivation |
|------------------------------|---------------|------------------------|-------------|------------|-----------------|
| `video_id` | `video_id` | Cast to string | `video_id` | `dim_video` | UK |
| `video_id` | (used for PK gen) | — | `video_sk` | `dim_video` | `row_number()` over `Window.orderBy("video_id")` |
| `match_id` | `match_id` | — | `match_id` | `dim_match` | UK (distinct from videos) |
| `match_id` | (used for PK gen) | — | `match_sk` | `dim_match` | `row_number()` over `Window.orderBy("match_id")` |
| `match_id` | (FK to dim_match) | Lookup `dim_match.match_sk` | `match_sk` | `dim_video` | LEFT JOIN to `dim_match` |
| `content_type` | `content_type` | Mapped via `CONTENT_TYPE_MAP` | `content_type` | `dim_video` | Transformed |
| `status` | `status` | — | `status` | `dim_video` | Passed through |
| `title` | `title` | — | `title` | `dim_video` | Passed through |
| `description` | `description` | — | `description` | `dim_video` | Passed through |
| `duration_sec` | `duration_sec` | — | `duration_sec` | `dim_video` | Passed through |
| `duration_sec` | `duration_min` | `duration_sec / 60` | `duration_min` | `dim_video` | Calculation |
| `competition.id` | `competition_id` | Flattened from struct | `competition_id` | `dim_video` | Flattened |
| `competition.id` | (normalized) | Map to `RSL` / `Kings_Cup` | `competition` | `dim_match` | Normalized |
| `temporal.kickoff_at` | `kickoff_at` | Flattened from struct | `kickoff_at` | `dim_match` | Flattened |
| `temporal.kickoff_at` | `kickoff_date` | Date portion | `kickoff_date` | `dim_match` | Date cast |
| `temporal.kickoff_at` | `kickoff_hour` | Hour portion | `kickoff_hour` | `dim_match` | Extraction |
| `temporal.live_start_at` | `live_start_at` | Flattened from struct | `live_start_at` | `dim_video` | Flattened |
| `temporal.live_start_at` | `live_start_date` | Date portion | `live_start_date` | `dim_video` | Date cast |
| `temporal.live_end_at` | `live_end_at` | Flattened from struct | `live_end_at` | `dim_video` | Flattened |
| `temporal.live_end_at` | `live_end_date` | Date portion | `live_end_date` | `dim_video` | Date cast |
| `created_at` | `created_at` | — | `created_at` | `dim_video` | Passed through |
| `created_at` | `created_date` | Date portion | `created_date` | `dim_video` | Date cast |
| `last_updated` | `last_updated` | — | `last_updated` | `dim_video` | Passed through |
| `tags` | `tags` | Array passed through | `tags` | `dim_video` | Passed through |
| `engagement_stats.views` | `stats_views` | Flattened | — | — | (Silver only) |
| `engagement_stats.likes` | `stats_likes` | Flattened | — | — | (Silver only) |
| `latent_popularity` | `latent_popularity` | — | `latent_popularity` | `dim_video` | Passed through |
| — | `gold_processed_at` | `current_timestamp()` | `gold_processed_at` | `dim_match`, `dim_video` | Metadata |
| — | `batch_id` | `yyyyMMdd_HHmmss` + `_gold_match` / `_gold_video` | `batch_id` | `dim_match`, `dim_video` | Metadata |

**dim_match additional columns** (not from Silver directly):
- `competition_id` (from Silver videos), `competition` (normalized), `is_derby` (always `False`), `is_playoff` (always `False`)

#### Source 5: Kafka `video_interactions` → Silver `events` → Gold `fact_event`, `fact_user_daily`, `fact_video_engagement`

**Silver Parsing**: JSON schema parsed from Kafka value; timestamp parsed with two format patterns; invalid → NULL + `dq_invalid_timestamp`.

| Raw Source Column (`video_interactions`) | Silver Column | Silver Transform Logic | Gold Column | Gold Table | Gold Derivation |
|------------------------------------------|---------------|------------------------|-------------|------------|-----------------|
| `event_id` | `event_id` | — | `event_id` | `fact_event` | UK |
| `event_id` | (used for PK gen) | — | `event_sk` | `fact_event` | `row_number()` over `Window.orderBy("event_id")`, cast long |
| `user_id` | `user_id` | — | `user_id` | `fact_event` | Passed through |
| `user_id` | (FK to dim_user) | Lookup `dim_user.user_sk` | `user_sk` | `fact_event` | LEFT JOIN to `dim_user` |
| `video_id` | `video_id` | — | `video_id` | `fact_event` | Passed through |
| `video_id` | (FK to dim_video) | Lookup `dim_video.video_sk` | `video_sk` | `fact_event` | LEFT JOIN to `dim_video` |
| `interaction_type` | `interaction_type` | Trim + lower | `interaction_type` | `fact_event` | Normalized |
| `watch_time_sec` | `watch_time_sec` | Cast to int | `watch_time_sec` | `fact_event` | Passed through |
| `device_type` | `device_type` | Trim + lower + legacy map | `device_type` | `fact_event` | Normalized |
| `device_type` | (FK to dim_device) | Lookup `dim_device.device_sk` | `device_sk` | `fact_event` | LEFT JOIN to `dim_device` |
| `event_timestamp` | `event_timestamp` | `to_timestamp()` (2 patterns) | `event_timestamp` | `fact_event` | Parsed |
| `event_timestamp` | `event_date` | Date portion | `event_date` | `fact_event` | Date cast |
| `event_timestamp` | `event_hour` | Hour portion | `event_hour` | `fact_event` | Extraction |
| `event_date` | (FK to dim_date) | Lookup `dim_date.date_sk` | `date_sk` | `fact_event` | LEFT JOIN to `dim_date` |
| — | `gold_processed_at` | `current_timestamp()` | `gold_processed_at` | `fact_event` | Metadata |
| — | `batch_id` | `yyyyMMdd_HHmmss` + `_gold_fact_event` | `batch_id` | `fact_event` | Metadata |

**fact_user_daily** (aggregated from `fact_event`, grouped by `user_sk` + `date_sk`):
| fact_event Column | Aggregation | fact_user_daily Column |
|-------------------|-------------|------------------------|
| `event_id` | count | `total_events` |
| `watch_time_sec` | sum | `total_watch_time_sec` |
| `video_sk` | count distinct | `videos_viewed` |
| `interaction_type` | count distinct | `distinct_interaction_types` |
| `interaction_type = 'play'` | count | `plays` |
| `interaction_type = 'complete'` | count | `completes` |
| `interaction_type = 'like'` | count | `likes` |
| `interaction_type = 'pause'` | count | `pauses` |
| `total_events > 0` | — | `is_active_day` |
| `total_watch_time_sec > 0` | — | `is_watch_day` |
| `completes > 0` | — | `is_complete_day` |
| `likes > 0` | — | `is_like_day` |
| `user_sk` | — | `user_sk` (FK → `dim_user`) |
| `date_sk` | — | `date_sk` (FK → `dim_date`) |

**fact_video_engagement** (aggregated from `fact_event`, grouped by `video_sk` + `date_sk`):
| fact_event Column | Aggregation | fact_video_engagement Column |
|-------------------|-------------|------------------------------|
| `interaction_type = 'play'` | count | `views` |
| `interaction_type = 'complete'` | count | `completes` |
| `interaction_type = 'like'` | count | `likes` |
| `interaction_type = 'pause'` | count | `pauses` |
| `watch_time_sec` | sum | `total_watch_time_sec` |
| `user_sk` | count distinct | `unique_viewers` |
| `user_sk` | count distinct (approx) | `unique_sessions` |
| `completes / views` | — | `completion_rate` |
| `likes / views` | — | `like_rate` |
| `total_watch_time_sec / views` | — | `avg_watch_time_sec` |
| `video_sk` | — | `video_sk` (FK → `dim_video`) |
| `date_sk` | — | `date_sk` (FK → `dim_date`) |

---

### 9.3 Metric & KPI Lineage (`Power BI → Gold → Silver → Simulation Origin`)

| Power BI KPI | Gold Column(s) | Gold Table | Silver Origin Table | Silver Transform | Simulation Origin (Factory / Generator) |
|--------------|----------------|------------|---------------------|------------------|------------------------------------------|
| **Active ARR** | `arr_usd` | `fact_subscription` | `silver.postgres_subscriptions` | `mrr_usd * 12` | `SubscriptionFactory` + `PaymentFactory` (plan_type, amount, billing period) |
| **Active MRR** | `mrr_usd` | `fact_subscription` | `silver.postgres_subscriptions` | `price_usd / (nominal_duration_days / 30)` | `SubscriptionFactory` + `PaymentFactory` |
| **Active Subscriptions** | `subscription_id` (count distinct where `is_active = TRUE`) | `fact_subscription` | `silver.postgres_subscriptions` | Passed through | `SubscriptionFactory` |
| **Collected Revenue** | `amount` (sum where `payment_status = "succeeded"`) | `fact_payment` | `silver.postgres_payments` | Cast `amount` to `decimal(10,2)` | `PaymentFactory` |
| **Billing Mismatch Rate** | `amount_mismatch_flag` (count TRUE / total count) | `fact_payment` | `silver.postgres_payments` | `abs(amount_usd - expected_amount_usd) > 0.01` | `PaymentFactory` + `SubscriptionFactory` (amount vs expected price) |
| **Total Event Plays** | count rows where `interaction_type = "play"` | `fact_event` | `silver.kafka_events` | Trim + lower `interaction_type` | `InteractionFactory` |
| **Total Watch Hours** | `SUM(watch_time_sec) / 3600` | `fact_event` | `silver.kafka_events` | Cast `watch_time_sec` to int | `InteractionFactory` |
| **Average DAU** | `AVERAGEX(VALUES(date), DISTINCTCOUNT(user_sk))` over `fact_user_daily` where `is_active_day = TRUE` | `fact_user_daily` | `silver.kafka_events` (aggregated) | Group by `user_sk` + `date_sk`, count events | `InteractionFactory` + `UserFactory` |
| **Average Watch Duration** | `SUM(watch_time_sec) / COUNT(*)` | `fact_event` | `silver.kafka_events` | Cast `watch_time_sec` to int | `InteractionFactory` |
| **Completion Rate** | `SUM(completes) / SUM(views)` | `fact_video_engagement` | `silver.kafka_events` (aggregated) | Count `complete` / Count `play` | `InteractionFactory` |


**Cross-Cutting Simulation Origins**:

| Concept | Simulation Class | Role in KPI Lineage |
|---------|-----------------|---------------------|
| User accounts | `UserFactory` | Drives `dim_user`, `fact_subscription.user_sk`, `fact_payment.user_sk`, `fact_user_daily.user_sk` |
| Subscriptions | `SubscriptionFactory` | Drives `fact_subscription`, `fact_payment.subscription_sk`, Active ARR/MRR |
| Payments | `PaymentFactory` | Drives `fact_payment`, Collected Revenue, Billing Mismatch Rate |
| Matches | `MatchFactory` | Drives `dim_match`, kickoff timing for `dim_video` |
| Videos | `VideoFactory` | Drives `dim_video`, `fact_video_engagement.video_sk` |
| Interactions | `InteractionFactory` | Drives `fact_event`, `fact_user_daily`, `fact_video_engagement` (plays, watch time, completes, likes) |
| Anomalies | `AnomalyCoordinator` | Injects 3.5% anomaly rate across all sources → visible as DQ flags, `price_mismatch_flag`, `amount_mismatch_flag` |
| Temporal alignment | `TemporalRegistry` | Ensures consistent `event_date`, `payment_date`, `start_date`, `end_date` across all fact tables |
</parameter>```markdown
## 9. End-to-End Data Lineage (Simulation-to-BI)

### 9.1 Entity & Table Lineage (`Simulation → Source → Bronze → Silver → Gold → DuckDB`)

**Simulation Source Classes** (`scripts/simulation/`):

| Simulation Factory Class | Source System | Source Table/Collection | Simulation Output Entity |
|--------------------------|---------------|-------------------------|--------------------------|
| `UserFactory` | PostgreSQL | `users` | `User` |
| `SubscriptionFactory` | PostgreSQL | `subscription` | `Subscription` |
| `PaymentFactory` | PostgreSQL | `payments` | `Payment` |
| `MatchFactory` | PostgreSQL + MongoDB | (no Postgres table) → drives `videos` | `Match` |
| `VideoFactory` | MongoDB | `videos` | `Video` |
| `InteractionFactory` | Kafka | `video_interactions` | `Interaction` |
| `AnomalyCoordinator` | All sources | All tables | Anomaly injection orchestration (3.5% target rate) |
| `TemporalRegistry` | All sources | All tables | Temporal consistency / timestamp alignment |

**Bronze Layer** (`scripts/storage/bronze/`):

| Stage | Script | Read From | Write Mode | Path | Tables/Partitions |
|-------|--------|-----------|------------|------|-------------------|
| Postgres → Bronze | `postgres_to_bronze.py` | PostgreSQL JDBC (`users`, `subscription`, `payments`, `plan_pricing`) | `overwrite` per `ingestion_date` | `s3a://.../bronze/postgres/ingestion_date=YYYY-MM-DD/{table}/` | `bronze.postgres_users`, `bronze.postgres_subscription`, `bronze.postgres_payments`, `bronze.postgres_plan_pricing` |
| MongoDB → Bronze | `mongo_to_bronze.py` | MongoDB `platform_db.videos` | `overwrite` per `ingestion_date` | `s3a://.../bronze/mongo/ingestion_date=YYYY-MM-DD/videos/` | `bronze.mongo_videos` |
| Kafka → Bronze | `kafka_to_bronze.py` | Aiven Cloud Kafka `video_interactions` (SSL) | `append` streaming sink | `s3a://.../bronze/kafka/ingestion_date=YYYY-MM-DD/` | `bronze.kafka_events` |

**Silver Layer** (`scripts/storage/silver/transforms/`):

| Stage | Script | Read From | Write Mode | Path | Output Tables |
|-------|--------|-----------|------------|------|---------------|
| Postgres → Silver | `postgres.py` | Bronze Postgres Parquet | `overwrite` per `ingestion_date` | `s3a://.../silver/postgres/{table}/` | `silver.postgres_users`, `silver.postgres_subscriptions`, `silver.postgres_payments` |
| MongoDB → Silver | `mongo.py` | Bronze Mongo Parquet | `overwrite` per `ingestion_date` | `s3a://.../silver/mongo/videos/` | `silver.mongo_videos` |
| Kafka → Silver | `kafka.py` | Bronze Kafka Parquet | `overwrite` (flat) | `s3a://.../silver/kafka/events/` | `silver.kafka_events` |

**Gold Layer** (`scripts/storage/gold/`):

| Stage | Script | Read From | Write Mode | Path | Output Tables |
|-------|--------|-----------|------------|------|---------------|
| Dimensions | `dim_date.py`, `dim_user.py`, `dim_device.py`, `dim_plan_pricing.py`, `dim_match.py`, `dim_video.py` | Silver tables | `overwrite` | `s3a://.../gold/{table}/` | `dim_date`, `dim_user`, `dim_device`, `dim_plan_pricing`, `dim_match`, `dim_video` |
| Facts | `fact_event.py`, `fact_subscription.py`, `fact_payment.py`, `fact_user_daily.py`, `fact_video_engagement.py` | Silver + Gold dims | `append` (atomic), `overwrite` (daily) | `s3a://.../gold/{table}/` | `fact_event`, `fact_subscription`, `fact_payment`, `fact_user_daily`, `fact_video_engagement` |

**Serving Layer** (`scripts/analytics_zone/dk.ipynb`):

| Stage | Component | Read From | Write To |
|-------|-----------|-----------|----------|
| DuckDB Materialization | `dk.ipynb` | Gold Parquet on MinIO (`read_parquet(..., hive_partitioning=true)`) | `analytics.duckdb` (11 tables) |
| Power BI | `sports_Analytics.pbix` | `analytics.duckdb` | Dashboard KPIs |

**Complete End-to-End Flow**:

```
UserFactory → PostgreSQL users → bronze.postgres_users → silver.postgres_users → dim_user → DuckDB dim_user → Power BI
SubscriptionFactory → PostgreSQL subscription → bronze.postgres_subscription → silver.postgres_subscriptions → dim_plan_pricing, fact_subscription → DuckDB → Power BI
PaymentFactory → PostgreSQL payments → bronze.postgres_payments → silver.postgres_payments → fact_payment → DuckDB → Power BI
MatchFactory → (drives VideoFactory) → (no direct Postgres table) → dim_match → DuckDB dim_match → Power BI
VideoFactory → MongoDB videos → bronze.mongo_videos → silver.mongo_videos → dim_video → DuckDB dim_video → Power BI
InteractionFactory → Kafka video_interactions → bronze.kafka_events → silver.kafka_events → fact_event, fact_user_daily, fact_video_engagement → DuckDB → Power BI
AnomalyCoordinator → injects anomalies into all source entities → propagated through all layers → visible as DQ flags and mismatch flags
TemporalRegistry → aligns all timestamps across sources → consistent event_date / date_sk across Gold
```

---

### 9.2 Source-to-Target Column Lineage (`Raw Source → Silver Transform → Gold Star Schema`)

**Internal metadata/DQ flags excluded** (e.g., `_ingestion_ts`, `_batch_id`, `_dq_flag`, `is_*`, `flag_*`, `dq_*`, `gold_processed_at`).

#### Source 1: PostgreSQL `users` → Silver `users` → Gold `dim_user`

| Raw Source Column (`users`) | Silver Column | Silver Transform Logic | Gold Column (`dim_user`) | Gold Derivation |
|-----------------------------|---------------|------------------------|--------------------------|-----------------|
| `user_id` | `user_id` | Cast UUID → String | `user_id` | UK, passed through |
| `user_id` | (used for PK gen) | — | `user_sk` | `row_number()` over `Window.orderBy("user_id")` |
| `email` | `email` | Trim whitespace | `email` | Passed through |
| `country` | `country` | — | `country` | Passed through |
| `created_at` | `created_at` | — | `created_at` | Passed through |
| `created_at` | `created_date` | Date portion extracted | `created_date` | Date cast |
| `last_login` | `last_login` | — | `last_login` | Passed through |
| `last_login` | `last_login_date` | Date portion extracted | `last_login_date` | Date cast |
| `account_status` | `account_status` | — | `account_status` | Passed through |
| — | `gold_processed_at` | `current_timestamp()` | `gold_processed_at` | Metadata |
| — | `batch_id` | `yyyyMMdd_HHmmss` + `_gold_user` | `batch_id` | Metadata |

#### Source 2: PostgreSQL `subscription` → Silver `subscriptions` → Gold `dim_plan_pricing` + `fact_subscription`

| Raw Source Column (`subscription`) | Silver Column | Silver Transform Logic | Gold Column | Gold Table | Gold Derivation |
|-----------------------------------|---------------|------------------------|-------------|------------|-----------------|
| `subscription_id` | `subscription_id` | Cast UUID → String | `subscription_id` | `fact_subscription` | UK |
| `subscription_id` | (used for PK gen) | — | `subscription_sk` | `fact_subscription` | `row_number()` over `Window.orderBy("subscription_id")` |
| `user_id` | `user_id` | Cast UUID → String | `user_id` | `fact_subscription` | Passed through |
| `user_id` | (FK to dim_user) | Lookup `dim_user.user_sk` | `user_sk` | `fact_subscription` | LEFT JOIN to `dim_user` |
| `plan_type` | `plan_type` | — | `plan_type` | `fact_subscription` | Passed through |
| `plan_type` | (lookup) | Match to `dim_plan_pricing.plan_type` | `plan_pricing_sk` | `fact_subscription` | LEFT JOIN to `dim_plan_pricing` |
| `start_date` | `start_date` | — | `start_date` | `fact_subscription` | Passed through |
| `start_date` | `start_date_day` | Date portion extracted | `start_date_day` | `fact_subscription` | Partition column |
| `end_date` | `end_date` | — | `end_date` | `fact_subscription` | Passed through |
| `end_date` | `end_date_day` | Date portion extracted | `end_date_day` | `fact_subscription` | Date cast |
| `is_active` | `is_active` | — | `is_active` | `fact_subscription` | Passed through |
| `auto_renew` | `auto_renew` | — | `auto_renew` | `fact_subscription` | Passed through |
| — | `nominal_duration_days` | Derived from plan/billing logic | `nominal_duration_days` | `fact_subscription` | Calculation |
| — | `mrr_usd` | `price_usd / (nominal_duration_days / 30)` | `mrr_usd` | `fact_subscription` | Calculation |
| — | `arr_usd` | `mrr_usd * 12` | `arr_usd` | `fact_subscription` | Calculation |
| — | `price_usd` | From `dim_plan_pricing.price` | `price_usd` | `fact_subscription` | Lookup |
| — | `is_truncated` | `end_date < start_date + nominal_duration_days` | `is_truncated` | `fact_subscription` | Calculation |
| — | `price_mismatch_flag` | `price_usd IS NULL` | `price_mismatch_flag` | `fact_subscription` | Integrity check |
| — | `gold_processed_at` | `current_timestamp()` | `gold_processed_at` | `fact_subscription` | Metadata |
| — | `batch_id` | `yyyyMMdd_HHmmss` + `_gold_fact_sub` | `batch_id` | `fact_subscription` | Metadata |

**Plan Pricing Source**: `dim_plan_pricing` is sourced from a **hardcoded authoritative pricing matrix** (not directly from `plan_pricing` table in this pipeline version):

| Matrix Row | `plan_type` | `billing_period` | `price` | `currency` | `valid_from` | `valid_to` |
|------------|-------------|------------------|---------|------------|--------------|------------|
| 1 | `free` | `monthly` | 0.00 | USD | 2025-01-01 | NULL |
| 2 | `free` | `quarterly` | 0.00 | USD | 2025-01-01 | NULL |
| 3 | `premium` | `monthly` | 9.99 | USD | 2025-01-01 | NULL |
| 4 | `premium` | `quarterly` | 14.99 | USD | 2025-01-01 | NULL |
| 5 | `premium` | `annual` | 29.99 | USD | 2025-01-01 | NULL |

Gold `dim_plan_pricing` columns: `plan_pricing_sk` (PK, row_number), `plan_type` (UK), `billing_period` (UK), `price`, `currency`, `features_json`, `valid_from`, `valid_to`, `gold_processed_at`, `batch_id`.

#### Source 3: PostgreSQL `payments` → Silver `payments` → Gold `fact_payment`

| Raw Source Column (`payments`) | Silver Column | Silver Transform Logic | Gold Column (`fact_payment`) | Gold Derivation |
|-------------------------------|---------------|------------------------|------------------------------|-----------------|
| `payment_id` | `payment_id` | Cast UUID → String | `payment_id` | UK |
| `payment_id` | (used for PK gen) | — | `payment_sk` | `row_number()` over `Window.orderBy("payment_id")` |
| `subscription_id` | `subscription_id` | Cast UUID → String | `subscription_id` | Passed through |
| `subscription_id` | (FK to fact_subscription) | Lookup `fact_subscription.subscription_sk` | `subscription_sk` | LEFT JOIN to `fact_subscription` |
| `user_id` | `user_id` | Cast UUID → String | `user_id` | Passed through |
| `user_id` | (FK to dim_user) | Lookup `dim_user.user_sk` | `user_sk` | LEFT JOIN to `dim_user` |
| `amount` | `amount` | Cast to `decimal(10,2)` | `amount` | Passed through |
| `currency` | `currency` | Normalize to upper | `currency` | Passed through |
| `payment_date` | `payment_date` | — | `payment_date` | Passed through |
| `payment_date` | `payment_date_day` | Date portion extracted | `payment_date_day` | Partition column |
| `payment_status` | `payment_status` | Map "success" → "succeeded" | `payment_status` | Normalized |
| `attempt_no` | `attempt_no` | — | `attempt_no` | Passed through |
| `billing_reason` | `billing_reason` | — | `billing_reason` | Passed through |
| — | `expected_amount_usd` | From `dim_plan_pricing.price` via subscription lookup | `expected_amount_usd` | Lookup |
| — | `amount_mismatch_flag` | `abs(amount_usd - expected_amount_usd) > 0.01` | `amount_mismatch_flag` | Calculation |
| — | `mismatch_pct` | `abs(amount_usd - expected_amount_usd) / expected_amount_usd * 100` | `mismatch_pct` | Calculation |
| — | `plan_pricing_sk` | From subscription's plan pricing lookup | `plan_pricing_sk` | LEFT JOIN to `dim_plan_pricing` |
| — | `gold_processed_at` | `current_timestamp()` | `gold_processed_at` | Metadata |
| — | `batch_id` | `yyyyMMdd_HHmmss` + `_gold_fact_pay` | `batch_id` | Metadata |

#### Source 4: MongoDB `videos` → Silver `videos` → Gold `dim_match` + `dim_video`

**Silver Flattening** (struct fields promoted to top-level):
- `competition.id` → `competition_id`
- `engagement_stats.views` → `stats_views`
- `engagement_stats.likes` → `stats_likes`

**Content Type Mapping** (`CONTENT_TYPE_MAP`): `vod` → `replay`, `clip` → `highlight`

| Raw Source Column (`videos`) | Silver Column | Silver Transform Logic | Gold Column | Gold Table | Gold Derivation |
|------------------------------|---------------|------------------------|-------------|------------|-----------------|
| `video_id` | `video_id` | Cast to string | `video_id` | `dim_video` | UK |
| `video_id` | (used for PK gen) | — | `video_sk` | `dim_video` | `row_number()` over `Window.orderBy("video_id")` |
| `match_id` | `match_id` | — | `match_id` | `dim_match` | UK (distinct from videos) |
| `match_id` | (used for PK gen) | — | `match_sk` | `dim_match` | `row_number()` over `Window.orderBy("match_id")` |
| `match_id` | (FK to dim_match) | Lookup `dim_match.match_sk` | `match_sk` | `dim_video` | LEFT JOIN to `dim_match` |
| `content_type` | `content_type` | Mapped via `CONTENT_TYPE_MAP` | `content_type` | `dim_video` | Transformed |
| `status` | `status` | — | `status` | `dim_video` | Passed through |
| `title` | `title` | — | `title` | `dim_video` | Passed through |
| `description` | `description` | — | `description` | `dim_video` | Passed through |
| `duration_sec` | `duration_sec` | — | `duration_sec` | `dim_video` | Passed through |
| `duration_sec` | `duration_min` | `duration_sec / 60` | `duration_min` | `dim_video` | Calculation |
| `competition.id` | `competition_id` | Flattened from struct | `competition_id` | `dim_video` | Flattened |
| `competition.id` | (normalized) | Map to `RSL` / `Kings_Cup` | `competition` | `dim_match` | Normalized |
| `temporal.kickoff_at` | `kickoff_at` | Flattened from struct | `kickoff_at` | `dim_match` | Flattened |
| `temporal.kickoff_at` | `kickoff_date` | Date portion | `kickoff_date` | `dim_match` | Date cast |
| `temporal.kickoff_at` | `kickoff_hour` | Hour portion | `kickoff_hour` | `dim_match` | Extraction |
| `temporal.live_start_at` | `live_start_at` | Flattened from struct | `live_start_at` | `dim_video` | Flattened |
| `temporal.live_start_at` | `live_start_date` | Date portion | `live_start_date` | `dim_video` | Date cast |
| `temporal.live_end_at` | `live_end_at` | Flattened from struct | `live_end_at` | `dim_video` | Flattened |
| `temporal.live_end_at` | `live_end_date` | Date portion | `live_end_date` | `dim_video` | Date cast |
| `created_at` | `created_at` | — | `created_at` | `dim_video` | Passed through |
| `created_at` | `created_date` | Date portion | `created_date` | `dim_video` | Date cast |
| `last_updated` | `last_updated` | — | `last_updated` | `dim_video` | Passed through |
| `tags` | `tags` | Array passed through | `tags` | `dim_video` | Passed through |
| `engagement_stats.views` | `stats_views` | Flattened | — | — | (Silver only) |
| `engagement_stats.likes` | `stats_likes` | Flattened | — | — | (Silver only) |
| `latent_popularity` | `latent_popularity` | — | `latent_popularity` | `dim_video` | Passed through |
| — | `gold_processed_at` | `current_timestamp()` | `gold_processed_at` | `dim_match`, `dim_video` | Metadata |
| — | `batch_id` | `yyyyMMdd_HHmmss` + `_gold_match` / `_gold_video` | `batch_id` | `dim_match`, `dim_video` | Metadata |

**dim_match additional columns** (not from Silver directly):
- `competition_id` (from Silver videos), `competition` (normalized), `is_derby` (always `False`), `is_playoff` (always `False`)

#### Source 5: Kafka `video_interactions` → Silver `events` → Gold `fact_event`, `fact_user_daily`, `fact_video_engagement`

**Silver Parsing**: JSON schema parsed from Kafka value; timestamp parsed with two format patterns; invalid → NULL + `dq_invalid_timestamp`.

| Raw Source Column (`video_interactions`) | Silver Column | Silver Transform Logic | Gold Column | Gold Table | Gold Derivation |
|------------------------------------------|---------------|------------------------|-------------|------------|-----------------|
| `event_id` | `event_id` | — | `event_id` | `fact_event` | UK |
| `event_id` | (used for PK gen) | — | `event_sk` | `fact_event` | `row_number()` over `Window.orderBy("event_id")`, cast long |
| `user_id` | `user_id` | — | `user_id` | `fact_event` | Passed through |
| `user_id` | (FK to dim_user) | Lookup `dim_user.user_sk` | `user_sk` | `fact_event` | LEFT JOIN to `dim_user` |
| `video_id` | `video_id` | — | `video_id` | `fact_event` | Passed through |
| `video_id` | (FK to dim_video) | Lookup `dim_video.video_sk` | `video_sk` | `fact_event` | LEFT JOIN to `dim_video` |
| `interaction_type` | `interaction_type` | Trim + lower | `interaction_type` | `fact_event` | Normalized |
| `watch_time_sec` | `watch_time_sec` | Cast to int | `watch_time_sec` | `fact_event` | Passed through |
| `device_type` | `device_type` | Trim + lower + legacy map | `device_type` | `fact_event` | Normalized |
| `device_type` | (FK to dim_device) | Lookup `dim_device.device_sk` | `device_sk` | `fact_event` | LEFT JOIN to `dim_device` |
| `event_timestamp` | `event_timestamp` | `to_timestamp()` (2 patterns) | `event_timestamp` | `fact_event` | Parsed |
| `event_timestamp` | `event_date` | Date portion | `event_date` | `fact_event` | Date cast |
| `event_timestamp` | `event_hour` | Hour portion | `event_hour` | `fact_event` | Extraction |
| `event_date` | (FK to dim_date) | Lookup `dim_date.date_sk` | `date_sk` | `fact_event` | LEFT JOIN to `dim_date` |
| — | `gold_processed_at` | `current_timestamp()` | `gold_processed_at` | `fact_event` | Metadata |
| — | `batch_id` | `yyyyMMdd_HHmmss` + `_gold_fact_event` | `batch_id` | `fact_event` | Metadata |

**fact_user_daily** (aggregated from `fact_event`, grouped by `user_sk` + `date_sk`):
| fact_event Column | Aggregation | fact_user_daily Column |
|-------------------|-------------|------------------------|
| `event_id` | count | `total_events` |
| `watch_time_sec` | sum | `total_watch_time_sec` |
| `video_sk` | count distinct | `videos_viewed` |
| `interaction_type` | count distinct | `distinct_interaction_types` |
| `interaction_type = 'play'` | count | `plays` |
| `interaction_type = 'complete'` | count | `completes` |
| `interaction_type = 'like'` | count | `likes` |
| `interaction_type = 'pause'` | count | `pauses` |
| `total_events > 0` | — | `is_active_day` |
| `total_watch_time_sec > 0` | — | `is_watch_day` |
| `completes > 0` | — | `is_complete_day` |
| `likes > 0` | — | `is_like_day` |
| `user_sk` | — | `user_sk` (FK → `dim_user`) |
| `date_sk` | — | `date_sk` (FK → `dim_date`) |

**fact_video_engagement** (aggregated from `fact_event`, grouped by `video_sk` + `date_sk`):
| fact_event Column | Aggregation | fact_video_engagement Column |
|-------------------|-------------|------------------------------|
| `interaction_type = 'play'` | count | `views` |
| `interaction_type = 'complete'` | count | `completes` |
| `interaction_type = 'like'` | count | `likes` |
| `interaction_type = 'pause'` | count | `pauses` |
| `watch_time_sec` | sum | `total_watch_time_sec` |
| `user_sk` | count distinct | `unique_viewers` |
| `user_sk` | count distinct (approx) | `unique_sessions` |
| `completes / views` | — | `completion_rate` |
| `likes / views` | — | `like_rate` |
| `total_watch_time_sec / views` | — | `avg_watch_time_sec` |
| `video_sk` | — | `video_sk` (FK → `dim_video`) |
| `date_sk` | — | `date_sk` (FK → `dim_date`) |

---

### 9.3 Metric & KPI Lineage (`Power BI → Gold → Silver → Simulation Origin`)

| Power BI KPI | Gold Column(s) | Gold Table | Silver Origin Table | Silver Transform | Simulation Origin (Factory / Generator) |
|--------------|----------------|------------|---------------------|------------------|------------------------------------------|
| **Active ARR** | `arr_usd` | `fact_subscription` | `silver.postgres_subscriptions` | `mrr_usd * 12` | `SubscriptionFactory` + `PaymentFactory` (plan_type, amount, billing period) |
| **Active MRR** | `mrr_usd` | `fact_subscription` | `silver.postgres_subscriptions` | `price_usd / (nominal_duration_days / 30)` | `SubscriptionFactory` + `PaymentFactory` |
| **Active Subscriptions** | `subscription_id` (count distinct where `is_active = TRUE`) | `fact_subscription` | `silver.postgres_subscriptions` | Passed through | `SubscriptionFactory` |
| **Collected Revenue** | `amount` (sum where `payment_status = "succeeded"`) | `fact_payment` | `silver.postgres_payments` | Cast `amount` to `decimal(10,2)` | `PaymentFactory` |
| **Billing Mismatch Rate** | `amount_mismatch_flag` (count TRUE / total count) | `fact_payment` | `silver.postgres_payments` | `abs(amount_usd - expected_amount_usd) > 0.01` | `PaymentFactory` + `SubscriptionFactory` (amount vs expected price) |
| **Total Event Plays** | count rows where `interaction_type = "play"` | `fact_event` | `silver.kafka_events` | Trim + lower `interaction_type` | `InteractionFactory` |
| **Total Watch Hours** | `SUM(watch_time_sec) / 3600` | `fact_event` | `silver.kafka_events` | Cast `watch_time_sec` to int | `InteractionFactory` |
| **Average DAU** | `AVERAGEX(VALUES(date), DISTINCTCOUNT(user_sk))` over `fact_user_daily` where `is_active_day = TRUE` | `fact_user_daily` | `silver.kafka_events` (aggregated) | Group by `user_sk` + `date_sk`, count events | `InteractionFactory` + `UserFactory` |
| **Average Watch Duration** | `SUM(watch_time_sec) / COUNT(*)` | `fact_event` | `silver.kafka_events` | Cast `watch_time_sec` to int | `InteractionFactory` |
| **Completion Rate** | `SUM(completes) / SUM(views)` | `fact_video_engagement` | `silver.kafka_events` (aggregated) | Count `complete` / Count `play` | `InteractionFactory` |
| **Like Rate** | `SUM(likes) / SUM(views)` | `fact_video_engagement` | `silver.kafka_events` (aggregated) | Count `like` / Count `play` | `InteractionFactory` |

**Cross-Cutting Simulation Origins**:

| Concept | Simulation Class | Role in KPI Lineage |
|---------|-----------------|---------------------|
| User accounts | `UserFactory` | Drives `dim_user`, `fact_subscription.user_sk`, `fact_payment.user_sk`, `fact_user_daily.user_sk` |
| Subscriptions | `SubscriptionFactory` | Drives `fact_subscription`, `fact_payment.subscription_sk`, Active ARR/MRR |
| Payments | `PaymentFactory` | Drives `fact_payment`, Collected Revenue, Billing Mismatch Rate |
| Matches | `MatchFactory` | Drives `dim_match`, kickoff timing for `dim_video` |
| Videos | `VideoFactory` | Drives `dim_video`, `fact_video_engagement.video_sk` |
| Interactions | `InteractionFactory` | Drives `fact_event`, `fact_user_daily`, `fact_video_engagement` (plays, watch time, completes, likes) |
| Anomalies | `AnomalyCoordinator` | Injects 3.5% anomaly rate across all sources → visible as DQ flags, `price_mismatch_flag`, `amount_mismatch_flag` |
| Temporal alignment | `TemporalRegistry` | Ensures consistent `event_date`, `payment_date`, `start_date`, `end_date` across all fact tables |


## Appendix: Key File References

| Component | File |
|-----------|------|
| Central config | `config.py` |
| Path builder | `scripts/storage/config/paths.py` |
| Spark session | `scripts/storage/config/spark.py` |
| I/O utils | `scripts/storage/config/io_utils.py` |
| Bronze: Postgres | `scripts/storage/bronze/postgres_to_bronze.py` |
| Bronze: MongoDB | `scripts/storage/bronze/mongo_to_bronze.py` |
| Bronze: Kafka | `scripts/storage/bronze/kafka_to_bronze.py` |
| Silver: Postgres | `scripts/storage/silver/transforms/postgres.py` |
| Silver: MongoDB | `scripts/storage/silver/transforms/mongo.py` |
| Silver: Kafka | `scripts/storage/silver/transforms/kafka.py` |
| Gold: dim_user | `scripts/storage/gold/dim_user.py` |
| Gold: dim_plan_pricing | `scripts/storage/gold/dim_plan_pricing.py` |
| Gold: dim_device | `scripts/storage/gold/dim_device.py` |
| Gold: dim_date | `scripts/storage/gold/dim_date.py` |
| Gold: dim_match | `scripts/storage/gold/dim_match.py` |
| Gold: dim_video | `scripts/storage/gold/dim_video.py` |
| Gold: fact_event | `scripts/storage/gold/fact_event.py` |
| Gold: fact_payment | `scripts/storage/gold/fact_payment.py` |
| Gold: fact_subscription | `scripts/storage/gold/fact_subscription.py` |
| Gold: fact_user_daily | `scripts/storage/gold/fact_user_daily.py` |
| Gold: fact_video_engagement | `scripts/storage/gold/fact_video_engagement.py` |
| Gold validation | `scripts/storage/gold/validation/run_validation.py` |
| DuckDB analytics | `scripts/analytics_zone/dk.ipynb` |
| Power BI | `scripts/analytics_zone/sports_Analytics.pbix` |
| Infrastructure | `docker-compose.yml` |

---

*Document generated from actual repository inspection. All paths, schemas, table names, DQ flags, row counts, and logic reflect the current implementation as of December 2026. Domain: Sports Streaming Platform (RSL, Kings_Cup).*
