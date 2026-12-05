# Gold Star Schema Data Dictionary

**Module 3** — Sports Streaming Platform (`RSL`, `Kings_Cup`)
**Layer**: Gold (Modeled Star Schema)
**Last Updated**: December 2026

> **Domain**: Sports streaming / video-on-demand platform. No fitness, gym, or workout concepts exist in this schema.

---

## Table of Contents

- [Gold Star Schema Data Dictionary](#gold-star-schema-data-dictionary)
  - [Table of Contents](#table-of-contents)
  - [Overview](#overview)
  - [Table Order \& Dependencies](#table-order--dependencies)
  - [Dimensions (6)](#dimensions-6)
    - [dim\_date](#dim_date)
    - [dim\_user](#dim_user)
    - [dim\_device](#dim_device)
    - [dim\_plan\_pricing](#dim_plan_pricing)
    - [dim\_match](#dim_match)
    - [dim\_video](#dim_video)
  - [Facts (5)](#facts-5)
    - [fact\_event](#fact_event)
    - [fact\_subscription](#fact_subscription)
    - [fact\_payment](#fact_payment)
    - [fact\_user\_daily](#fact_user_daily)
    - [fact\_video\_engagement](#fact_video_engagement)
  - [Power BI DAX Measures](#power-bi-dax-measures)

---

## Overview

The Gold layer implements a **star schema** on MinIO (`s3a://.../gold/`) using Apache Spark/PySpark. All tables are written as Parquet and loaded into the DuckDB analytics warehouse (`analytics.duckdb`) via `read_parquet(..., hive_partitioning=true)` for Power BI consumption.

**Surrogate Key Convention**: All `*_sk` keys are deterministic `row_number()` over a `Window.orderBy(...)`. There are **no `-1` unknown keys**. Facts join to dimensions via `LEFT JOIN`; unmatched keys remain `NULL`.

**Write Modes**:
- Dimensions: `mode("overwrite")` (SCD Type 1 — full snapshot refresh)
- Facts: `mode("append")` for `fact_event`, `fact_subscription`, `fact_payment`; `mode("overwrite")` for daily aggregates `fact_user_daily`, `fact_video_engagement`

**Data Quality Gates**: Dimensions drop rows that fail any critical DQ flag (Entity Quality Gate). Facts preserve `NULL` foreign keys for events/subscriptions whose dimension rows were dropped by upstream quality gates.

---

## Table Order & Dependencies

| Order | Table | Type | Depends On | Partition By |
|-------|-------|------|------------|--------------|
| 1 | `dim_date` | Dimension | None | None |
| 2 | `dim_user` | Dimension | Silver `users` (PostgreSQL) | None |
| 3 | `dim_device` | Dimension | Static factory master | None |
| 4 | `dim_plan_pricing` | Dimension | Hardcoded authoritative matrix | None |
| 5 | `dim_match` | Dimension | Silver `videos` (MongoDB) | None |
| 6 | `dim_video` | Dimension | Silver `videos` + `dim_match` | None |
| 7 | `fact_event` | Fact | Silver `events` + dims | `date_sk` |
| 8 | `fact_subscription` | Fact | Silver `subscriptions` + `payments` + dims | `start_date_day` |
| 9 | `fact_payment` | Fact | Silver `payments` + `fact_subscription` + dims | `payment_date_day` |
| 10 | `fact_user_daily` | Fact | `fact_event` | `date_sk` |
| 11 | `fact_video_engagement` | Fact | `fact_event` | `date_sk` |

---

## Dimensions (6)

### dim_date

| Property | Value |
|----------|-------|
| **Grain** | One row per calendar day |
| **Source Table(s)** | Generated (deterministic date range) |
| **Partitioning** | None |
| **Write Mode** | `overwrite` |

**Date Range**: `2025-01-01` to `2027-12-31` (1,095 rows)

| Column Name | Data Type | Key Type | Nullable | Business Definition / Calculation Logic |
|-------------|-----------|----------|----------|------------------------------------------|
| `date_sk` | IntegerType | PK | No | Surrogate key: `date` formatted as `YYYYMMDD` integer |
| `date` | DateType | UK | No | Calendar date |
| `year` | IntegerType | Attribute | No | Calendar year extracted from `date` |
| `year_month` | IntegerType | Attribute | No | `year * 100 + month` (e.g., 202601) |
| `year_quarter` | StringType | Attribute | No | Concatenation `year || "-Q" || quarter` (e.g., "2026-Q1") |
| `quarter` | IntegerType | Attribute | No | Quarter of year (1–4) |
| `quarter_name` | StringType | Attribute | No | `"Q" || quarter` (e.g., "Q1") |
| `month` | IntegerType | Attribute | No | Month of year (1–12) |
| `month_name` | StringType | Attribute | No | Full month name ('January'–'December') |
| `month_short` | StringType | Attribute | No | Abbreviated month name ('Jan'–'Dec') |
| `week_of_year` | IntegerType | Attribute | No | ISO week of year (1–53) |
| `week_of_month` | IntegerType | Attribute | No | `ceil(day_of_month / 7)` |
| `year_week` | IntegerType | Attribute | No | `year * 100 + week_of_year` |
| `day_of_month` | IntegerType | Attribute | No | Day of month (1–31) |
| `day_of_year` | IntegerType | Attribute | No | Day of year (1–366) |
| `day_of_week` | IntegerType | Attribute | No | ISO day of week: 1=Monday … 7=Sunday |
| `day_name` | StringType | Attribute | No | Full day name ('Monday'–'Sunday') |
| `day_short` | StringType | Attribute | No | Abbreviated day name ('Mon'–'Sun') |
| `is_weekend` | BooleanType | Attribute | No | `dayofweek(date) IS IN (1, 7)` (Sunday or Saturday) |
| `is_month_start` | BooleanType | Attribute | No | `dayofmonth(date) == 1` |
| `is_month_end` | BooleanType | Attribute | No | `dayofmonth(date) == last_day(date)` |
| `is_quarter_start` | BooleanType | Attribute | No | Month IN (1,4,7,10) AND day_of_month == 1 |
| `is_quarter_end` | BooleanType | Attribute | No | Month IN (3,6,9,12) AND day_of_month == last_day(date) |
| `is_year_start` | BooleanType | Attribute | No | Month == 1 AND day_of_month == 1 |
| `is_year_end` | BooleanType | Attribute | No | Month == 12 AND day_of_month == 31 |

---

### dim_user

| Property | Value |
|----------|-------|
| **Grain** | One row per user (latest snapshot wins — SCD Type 1) |
| **Source Table(s)** | Silver `users` (PostgreSQL) |
| **Partitioning** | None |
| **Write Mode** | `overwrite` |

**Entity Quality Gate**: Drops rows where ANY critical flag is `True`: `is_missing_email`, `is_invalid_country`, `is_last_login_before_created`, `is_invalid_account_status`.

| Column Name | Data Type | Key Type | Nullable | Business Definition / Calculation Logic |
|-------------|-----------|----------|----------|------------------------------------------|
| `user_sk` | IntegerType | PK | No | Surrogate key: `row_number()` over `Window.orderBy("user_id")` |
| `user_id` | StringType | UK | No | Natural key from Silver users |
| `email` | StringType | Attribute | Yes | User email address |
| `country` | StringType | Attribute | Yes | User country code |
| `created_at` | TimestampType | Attribute | No | Account creation timestamp |
| `last_login` | TimestampType | Attribute | Yes | Most recent login timestamp |
| `account_status` | StringType | Attribute | Yes | Account status value |
| `created_date` | DateType | Attribute | No | Date portion of `created_at` (for partitioning) |
| `last_login_date` | DateType | Attribute | Yes | Date portion of `last_login` |
| `gold_processed_at` | TimestampType | Metadata | No | Ingestion timestamp |
| `batch_id` | StringType | Metadata | No | Batch identifier (`yyyyMMdd_HHmmss` + `_gold_user`) |

---

### dim_device

| Property | Value |
|----------|-------|
| **Grain** | One row per device type |
| **Source Table(s)** | Static factory master (`DEVICE_MASTER`) aligned with `InteractionFactory.DEVICES = ("mobile", "tv", "web")` |
| **Partitioning** | None |
| **Write Mode** | `overwrite` |

| Column Name | Data Type | Key Type | Nullable | Business Definition / Calculation Logic |
|-------------|-----------|----------|----------|------------------------------------------|
| `device_sk` | IntegerType | PK | No | Surrogate key: `row_number()` over `Window.orderBy("device_type")` |
| `device_type` | StringType | UK | No | Device type: `mobile`, `tv`, or `web` |
| `device_label` | StringType | Attribute | No | Human-readable label ("Mobile Phone", "Smart TV", "Web Browser") |
| `device_category` | StringType | Attribute | No | Device category matching `device_type` |
| `is_active` | IntegerType | Attribute | No | Active flag: `1` = active |

---

### dim_plan_pricing

| Property | Value |
|----------|-------|
| **Grain** | One row per plan type + billing period combination |
| **Source Table(s)** | Hardcoded authoritative pricing matrix (authoritative seed, no external dependency) |
| **Partitioning** | None |
| **Write Mode** | `overwrite` |

**Pricing Matrix** (5 configurations):
- `free` / `monthly` / $0.00 / 30-day
- `free` / `quarterly` / $0.00 / 90-day
- `premium` / `monthly` / $9.99 / 30-day
- `premium` / `quarterly` / $14.99 / 90-day
- `premium` / `annual` / $29.99 / 365-day

| Column Name | Data Type | Key Type | Nullable | Business Definition / Calculation Logic |
|-------------|-----------|----------|----------|------------------------------------------|
| `plan_pricing_sk` | IntegerType | PK | No | Surrogate key: `row_number()` over `Window.orderBy("plan_type", "billing_period")` |
| `plan_type` | StringType | UK | No | Plan type: `free` or `premium` |
| `billing_period` | StringType | UK | No | Billing period: `monthly`, `quarterly`, or `annual` |
| `price` | DecimalType(10,2) | Attribute | No | Plan price in USD |
| `currency` | StringType | Attribute | No | Currency code (`USD`) |
| `features_json` | StringType | Attribute | Yes | JSON string of plan features (max_videos, hd, offline, concurrent_streams) |
| `valid_from` | StringType | Attribute | No | ISO date string when pricing becomes valid |
| `valid_to` | StringType | Attribute | Yes | ISO date string when pricing expires (`NULL` = current) |

---

### dim_match

| Property | Value |
|----------|-------|
| **Grain** | One row per match |
| **Source Table(s)** | Silver `videos` (MongoDB) — distinct `match_id` |
| **Partitioning** | None |
| **Write Mode** | `overwrite` |

**Competition Normalization**: Maps `competition_id` values to canonical set (`RSL`, `Kings_Cup`). `home_team`, `away_team`, and `season` are not available in Silver; `is_derby` and `is_playoff` are always `False`.

| Column Name | Data Type | Key Type | Nullable | Business Definition / Calculation Logic |
|-------------|-----------|----------|----------|------------------------------------------|
| `match_sk` | IntegerType | PK | No | Surrogate key: `row_number()` over `Window.orderBy("match_id")` |
| `match_id` | StringType | UK | No | Natural match identifier |
| `competition_id` | StringType | Attribute | Yes | Raw competition identifier from Silver videos |
| `competition` | StringType | Attribute | Yes | Normalized competition (`RSL`, `Kings_Cup`, or `NULL`) |
| `kickoff_at` | TimestampType | Attribute | Yes | Match kickoff timestamp |
| `kickoff_date` | DateType | Attribute | Yes | Date portion of `kickoff_at` |
| `kickoff_hour` | IntegerType | Attribute | Yes | Hour of day from `kickoff_at` |
| `is_derby` | BooleanType | Attribute | No | Always `False` (not derivable from Silver data) |
| `is_playoff` | BooleanType | Attribute | No | Always `False` (not derivable from Silver data) |
| `gold_processed_at` | TimestampType | Metadata | No | Ingestion timestamp |
| `batch_id` | StringType | Metadata | No | Batch identifier (`yyyyMMdd_HHmmss` + `_gold_match`) |

---

### dim_video

| Property | Value |
|----------|-------|
| **Grain** | One row per video |
| **Source Table(s)** | Silver `videos` (MongoDB) + `dim_match` (LEFT JOIN for `match_sk`) |
| **Partitioning** | None |
| **Write Mode** | `overwrite` |

**Entity Quality Gate**: Drops rows where ANY `flag_*` data quality flag is `True` (14 flags covering content_type, status, competition, duration, temporal order, tags, etc.).

**Silver only has `competition_id` (no `competition` column); `match_sk` comes from LEFT JOIN to `dim_match` (unmatched → `NULL`).**

| Column Name | Data Type | Key Type | Nullable | Business Definition / Calculation Logic |
|-------------|-----------|----------|----------|------------------------------------------|
| `video_sk` | IntegerType | PK | No | Surrogate key: `row_number()` over `Window.orderBy("video_id")` |
| `video_id` | StringType | UK | No | Natural video identifier |
| `match_sk` | IntegerType | FK → `dim_match` | Yes | Foreign key to match dimension |
| `content_type` | StringType | Attribute | Yes | Video content type (e.g., `replay`, `highlight`, `live`) |
| `status` | StringType | Attribute | Yes | Video status |
| `title` | StringType | Attribute | Yes | Video title |
| `description` | StringType | Attribute | Yes | Video description |
| `duration_sec` | IntegerType | Attribute | Yes | Duration in seconds |
| `duration_min` | IntegerType | Attribute | Yes | Duration in minutes |
| `latent_popularity` | IntegerType | Attribute | Yes | Latent popularity score |
| `live_start_at` | TimestampType | Attribute | Yes | Live stream start timestamp |
| `live_end_at` | TimestampType | Attribute | Yes | Live stream end timestamp |
| `kickoff_at` | TimestampType | Attribute | Yes | Associated match kickoff timestamp |
| `created_at` | TimestampType | Attribute | Yes | Video creation timestamp |
| `last_updated` | TimestampType | Attribute | Yes | Last update timestamp |
| `created_date` | DateType | Attribute | Yes | Date portion of `created_at` |
| `kickoff_date` | DateType | Attribute | Yes | Date portion of `kickoff_at` |
| `live_start_date` | DateType | Attribute | Yes | Date portion of `live_start_at` |
| `live_end_date` | DateType | Attribute | Yes | Date portion of `live_end_at` |
| `tags` | ArrayType(StringType) | Attribute | Yes | Array of video tags |
| `competition_id` | StringType | Attribute | Yes | Competition identifier from Silver |
| `gold_processed_at` | TimestampType | Metadata | No | Ingestion timestamp |
| `batch_id` | StringType | Metadata | No | Batch identifier (`yyyyMMdd_HHmmss` + `_gold_video`) |

---

## Facts (5)

### fact_event

| Property | Value |
|----------|-------|
| **Grain** | One row per interaction event (atomic event fact) |
| **Source Table(s)** | Silver `events` (Kafka) + `dim_user`, `dim_video`, `dim_device`, `dim_date` |
| **Partitioning** | `date_sk` |
| **Write Mode** | `append` |

**Entity Quality Gate**: Drops rows where ANY `dq_*` data quality flag is `True` (12 flags).

**Surrogate keys assigned via LEFT JOIN**: `user_sk`, `video_sk`, `device_sk`, `date_sk`. Unmatched keys remain `NULL` (no `-1` unknown key convention).

**Z-Order**: Sorted by `event_date`, `user_sk`, `video_sk` for downstream partitioning optimization.

| Column Name | Data Type | Key Type | Nullable | Business Definition / Calculation Logic |
|-------------|-----------|----------|----------|------------------------------------------|
| `event_sk` | LongType | PK | No | Surrogate key: `row_number()` over `Window.orderBy("event_id")`, cast to long |
| `user_sk` | IntegerType | FK → `dim_user` | Yes | Surrogate key to user dimension |
| `video_sk` | IntegerType | FK → `dim_video` | Yes | Surrogate key to video dimension |
| `device_sk` | IntegerType | FK → `dim_device` | Yes | Surrogate key to device dimension |
| `date_sk` | IntegerType | FK → `dim_date` | No | Surrogate key to date dimension (from `event_date`) |
| `event_id` | StringType | UK | No | Natural event identifier |
| `user_id` | StringType | Attribute | Yes | Natural user identifier |
| `video_id` | StringType | Attribute | Yes | Natural video identifier |
| `interaction_type` | StringType | Attribute | Yes | Interaction type: `play`, `pause`, `complete`, `like` |
| `watch_time_sec` | IntegerType | Measure | Yes | Watch time in seconds |
| `device_type` | StringType | Attribute | Yes | Device type string (denormalized for debugging) |
| `event_timestamp` | TimestampType | Attribute | Yes | Event timestamp |
| `event_date` | DateType | Attribute | Yes | Date portion of `event_timestamp` |
| `event_hour` | IntegerType | Attribute | Yes | Hour of day from `event_timestamp` |
| `gold_processed_at` | TimestampType | Metadata | No | Ingestion timestamp |
| `batch_id` | StringType | Metadata | No | Batch identifier (`yyyyMMdd_HHmmss` + `_gold_fact_event`) |

---

### fact_subscription

| Property | Value |
|----------|-------|
| **Grain** | One row per subscription |
| **Source Table(s)** | Silver `subscriptions` (PostgreSQL) + Silver `payments` (for amount lookup) + `dim_user`, `dim_plan_pricing` |
| **Partitioning** | `start_date_day` |
| **Write Mode** | `append` |

**Payments**: Deduplicated per `subscription_id` (prefer `attempt_no=1`, else earliest `payment_date`).

**Duration & Billing Period**: Premium — mapped from `amount` ($9.99→30/monthly, $14.99→90/quarterly, $29.99→365/annual). Free — derived from `datediff(end_date, start_date)` snapped to nearest tier (≤60→30/monthly, ≤180→90/quarterly, else→365/annual).

**MRR**: `price_usd / (nominal_duration_days / 30)`. **ARR**: `MRR * 12`.

**Cross-table Integrity**: `price_mismatch_flag` is `True` when `price_usd` is NULL (no matching pricing tier found — observed for ~3.5% anomaly-rate records such as `INVALID_PLAN`).

| Column Name | Data Type | Key Type | Nullable | Business Definition / Calculation Logic |
|-------------|-----------|----------|----------|------------------------------------------|
| `subscription_sk` | IntegerType | PK | No | Surrogate key: `row_number()` over `Window.orderBy("subscription_id")` |
| `user_sk` | IntegerType | FK → `dim_user` | No | Surrogate key to user dimension |
| `plan_pricing_sk` | IntegerType | FK → `dim_plan_pricing` | Yes | Surrogate key to plan pricing dimension |
| `subscription_id` | StringType | UK | No | Natural subscription identifier |
| `user_id` | StringType | Attribute | No | Natural user identifier |
| `plan_type` | StringType | Attribute | No | Plan type: `free` or `premium` |
| `billing_period` | StringType | Attribute | Yes | Derived billing period: `monthly`, `quarterly`, or `annual` |
| `start_date` | TimestampType | Attribute | No | Subscription start timestamp |
| `end_date` | TimestampType | Attribute | Yes | Subscription end timestamp |
| `is_active` | BooleanType | Attribute | No | Subscription active flag |
| `auto_renew` | BooleanType | Attribute | No | Auto-renew flag |
| `start_date_day` | DateType | Attribute | No | Date portion of `start_date` (partition column) |
| `end_date_day` | DateType | Attribute | Yes | Date portion of `end_date` |
| `nominal_duration_days` | IntegerType | Attribute | Yes | Derived nominal duration in days |
| `mrr_usd` | DecimalType(10,2) | Measure | Yes | Monthly Recurring Revenue = `price_usd / (nominal_duration_days / 30)` |
| `arr_usd` | DecimalType(10,2) | Measure | Yes | Annual Recurring Revenue = `mrr_usd * 12` |
| `price_usd` | DecimalType(10,2) | Measure | Yes | Base price from `dim_plan_pricing` |
| `is_truncated` | BooleanType | Attribute | No | `end_date < start_date + nominal_duration_days` (when both known) |
| `price_mismatch_flag` | BooleanType | Attribute | No | `True` when `price_usd` is NULL (cross-table integrity failure) |
| `gold_processed_at` | TimestampType | Metadata | No | Ingestion timestamp |
| `batch_id` | StringType | Metadata | No | Batch identifier (`yyyyMMdd_HHmmss` + `_gold_fact_sub`) |

---

### fact_payment

| Property | Value |
|----------|-------|
| **Grain** | One row per payment attempt |
| **Source Table(s)** | Silver `payments` (PostgreSQL) + `dim_user` + `fact_subscription` + `dim_plan_pricing` |
| **Partitioning** | `payment_date_day` |
| **Write Mode** | `append` |

**Cross-Table Integrity**: Validates transaction amount against authoritative price in `dim_plan_pricing` based on plan type and billing period (via subscription join). Non-USD currencies flagged as mismatch.

**`expected_amount_usd`**: Authoritative price from `dim_plan_pricing` for the subscription's plan/billing combination.

**`amount_mismatch_flag`**: `True` when `abs(amount_usd - expected_amount_usd) > 0.01` (both non-NULL).

**`mismatch_pct`**: `abs(amount_usd - expected_amount_usd) / expected_amount_usd * 100`.

| Column Name | Data Type | Key Type | Nullable | Business Definition / Calculation Logic |
|-------------|-----------|----------|----------|------------------------------------------|
| `payment_sk` | IntegerType | PK | No | Surrogate key: `row_number()` over `Window.orderBy("payment_id")` |
| `user_sk` | IntegerType | FK → `dim_user` | No | Surrogate key to user dimension |
| `subscription_sk` | IntegerType | FK → `fact_subscription` | Yes | Surrogate key to subscription fact |
| `plan_pricing_sk` | IntegerType | FK → `dim_plan_pricing` | Yes | Surrogate key to plan pricing dimension |
| `payment_id` | StringType | UK | No | Natural payment identifier |
| `subscription_id` | StringType | Attribute | No | Natural subscription identifier |
| `user_id` | StringType | Attribute | No | Natural user identifier (implicit core field mapped to `user_sk`) |
| `amount` | DecimalType(10,2) | Measure | No | Transaction amount |
| `currency` | StringType | Attribute | No | Currency code (normalized to upper) |
| `payment_date` | TimestampType | Attribute | No | Payment timestamp |
| `payment_status` | StringType | Attribute | No | Payment status |
| `attempt_no` | IntegerType | Attribute | No | Payment attempt number |
| `billing_reason` | StringType | Attribute | Yes | Billing reason |
| `payment_date_day` | DateType | Attribute | No | Date portion of `payment_date` (partition column) |
| `expected_amount_usd` | DecimalType(10,2) | Attribute | Yes | Authoritative expected amount from `dim_plan_pricing` |
| `amount_mismatch_flag` | BooleanType | Attribute | No | `True` when actual vs expected differ by > $0.01 |
| `mismatch_pct` | DecimalType(5,2) | Measure | Yes | Mismatch percentage |
| `gold_processed_at` | TimestampType | Metadata | No | Ingestion timestamp |
| `batch_id` | StringType | Metadata | No | Batch identifier (`yyyyMMdd_HHmmss` + `_gold_fact_pay`) |

---

### fact_user_daily

| Property | Value |
|----------|-------|
| **Grain** | One row per user per day (daily snapshot aggregate) |
| **Source Table(s)** | Aggregated from `fact_event` |
| **Partitioning** | `date_sk` |
| **Write Mode** | `overwrite` |

**Filter**: Only events with valid `user_sk` are included.

**Boolean Markers**: `is_active_day` (events > 0), `is_watch_day` (watch time > 0), `is_complete_day` (completes > 0), `is_like_day` (likes > 0).

| Column Name | Data Type | Key Type | Nullable | Business Definition / Calculation Logic |
|-------------|-----------|----------|----------|------------------------------------------|
| `user_sk` | IntegerType | FK → `dim_user` | No | Surrogate key to user dimension |
| `date_sk` | IntegerType | FK → `dim_date` | No | Surrogate key to date dimension |
| `user_id` | StringType | Attribute | No | Natural user identifier |
| `event_date` | DateType | Attribute | No | Event date |
| `total_events` | LongType | Measure | No | Count of all interactions |
| `total_watch_time_sec` | LongType | Measure | No | Sum of `watch_time_sec` |
| `videos_viewed` | LongType | Measure | No | Count of distinct `video_sk` |
| `distinct_interaction_types` | IntegerType | Measure | No | Count of distinct `interaction_type` values |
| `plays` | LongType | Measure | No | Count of `play` interactions |
| `completes` | LongType | Measure | No | Count of `complete` interactions |
| `likes` | LongType | Measure | No | Count of `like` interactions |
| `pauses` | LongType | Measure | No | Count of `pause` interactions |
| `is_active_day` | BooleanType | Attribute | No | `total_events > 0` |
| `is_watch_day` | BooleanType | Attribute | No | `total_watch_time_sec > 0` |
| `is_complete_day` | BooleanType | Attribute | No | `completes > 0` |
| `is_like_day` | BooleanType | Attribute | No | `likes > 0` |
| `gold_processed_at` | TimestampType | Metadata | No | Ingestion timestamp |
| `batch_id` | StringType | Metadata | No | Batch identifier (`yyyyMMdd_HHmmss` + `_gold_fact_usr_daily`) |

---

### fact_video_engagement

| Property | Value |
|----------|-------|
| **Grain** | One row per video per day (daily pre-aggregated engagement fact) |
| **Source Table(s)** | Aggregated from `fact_event` |
| **Partitioning** | `date_sk` |
| **Write Mode** | `overwrite` |

**Filter**: Only events with valid `video_sk` are included.

**Additive Measures**: `views` (count of `play`), `completes` (count of `complete`), `likes` (count of `like`), `pauses` (count of `pause`), `total_watch_time_sec` (sum of `watch_time_sec`), `unique_viewers` (distinct `user_sk`), `unique_sessions` (approximated by distinct `user_sk` per day per video).

**Calculated Rates**: `completion_rate` = `completes / views`, `like_rate` = `likes / views`, `avg_watch_time_sec` = `total_watch_time_sec / views`.

| Column Name | Data Type | Key Type | Nullable | Business Definition / Calculation Logic |
|-------------|-----------|----------|----------|------------------------------------------|
| `video_sk` | IntegerType | FK → `dim_video` | No | Surrogate key to video dimension |
| `date_sk` | IntegerType | FK → `dim_date` | No | Surrogate key to date dimension |
| `video_id` | StringType | Attribute | No | Natural video identifier |
| `event_date` | DateType | Attribute | No | Event date |
| `views` | LongType | Measure | No | Count of `play` interactions |
| `completes` | LongType | Measure | No | Count of `complete` interactions |
| `likes` | LongType | Measure | No | Count of `like` interactions |
| `pauses` | LongType | Measure | No | Count of `pause` interactions |
| `total_watch_time_sec` | LongType | Measure | No | Sum of `watch_time_sec` |
| `unique_viewers` | LongType | Measure | No | Count of distinct `user_sk` |
| `unique_sessions` | LongType | Measure | No | Approximated distinct sessions (distinct `user_sk`) |
| `completion_rate` | DecimalType(5,4) | Measure | Yes | `completes / views` (NULL if views = 0) |
| `like_rate` | DecimalType(5,4) | Measure | Yes | `likes / views` (NULL if views = 0) |
| `avg_watch_time_sec` | DecimalType(10,2) | Measure | Yes | `total_watch_time_sec / views` (NULL if views = 0) |
| `gold_processed_at` | TimestampType | Metadata | No | Ingestion timestamp |
| `batch_id` | StringType | Metadata | No | Batch identifier (`yyyyMMdd_HHmmss` + `_gold_fact_vid_eng`) |

---

## Power BI DAX Measures

The following semantic KPI measures are documented for the `sports_Analytics.pbix` dashboard, sourced from the Gold star schema tables above.

| Measure | Formula Logic | Source Table(s) |
|---------|---------------|-----------------|
| **Active ARR** | Sum of `arr_usd` from `fact_subscription` where `is_active = TRUE` | `fact_subscription` |
| **Active MRR** | Sum of `mrr_usd` from `fact_subscription` where `is_active = TRUE` | `fact_subscription` |
| **Active Subscriptions** | Count of rows (or distinct `subscription_id`) from `fact_subscription` where `is_active = TRUE` | `fact_subscription` |
| **Collected Revenue** | Sum of `amount` from `fact_payment` where `payment_status = "succeeded"` | `fact_payment` |
| **Billing Mismatch Rate** | `COUNTROWS(fact_payment WHERE amount_mismatch_flag = TRUE) / COUNTROWS(fact_payment)` | `fact_payment` |
| **Total Event Plays** | Count of rows in `fact_event` where `interaction_type = "play"` | `fact_event` |
| **Total Watch Hours** | `SUM(fact_event[watch_time_sec]) / 3600` | `fact_event` |
| **Average DAU** | `AVERAGEX(VALUES(dim_date[date]), DISTINCTCOUNT(fact_user_daily[user_sk]))` filtered to active days | `fact_user_daily`, `dim_date` |
| **Average Watch Duration** | `DIVIDE(SUM(fact_event[watch_time_sec]), [Total Event Plays], 0)` — average watch time per **play event** only | `fact_event` |
| **Completion Rate** | `DIVIDE(SUM(fact_video_engagement[completes]), SUM(fact_video_engagement[views]))` | `fact_video_engagement` |


> **Note on NULL FKs**: Because Gold facts use `LEFT JOIN` to dimensions (unmatched keys remain `NULL` rather than `-1`), Power BI relationships on surrogate keys should be configured to handle `NULL` values appropriately. Orphan counts observed in DuckDB FK integrity checks: `fact_event → dim_user` (194), `fact_event → dim_video` (156), `fact_subscription → dim_plan_pricing` (246); all other FKs have 0 orphans.

---

*Document generated from actual repository inspection of `scripts/storage/gold/dim_*.py`, `scripts/storage/gold/fact_*.py`, and `README.md` KPI documentation. Domain: Sports Streaming Platform (`RSL`, `Kings_Cup`). Last Updated: December 2026.*
