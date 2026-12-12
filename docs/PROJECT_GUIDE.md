# AtmoSync — Complete Project Technical Guide

Comprehensive technical reference covering the end-to-end **AtmoSync – Micro-Climate Arbitrage Analytics** platform across Weeks 1–4: Python ingestion and validation, Apache Kafka 3.9.0 (KRaft) streaming, PostgreSQL 16 storage and query optimization, dbt Core 1.11 transformations and data tests, Python spoilage-risk & mock arbitrage analytics, Windows Task Scheduler automation, deduplicated risk/arbitrage alerting, Apache Superset 4.1.1 dashboard visualizations and RBAC, setup runbook, SQL checks, and mentor Q&A.

> **Database Architecture Note:** AtmoSync uses **PostgreSQL 16** (managed via DBeaver / `psql`) instead of Snowflake, substituting PostgreSQL covering/expression/partial indexes and concurrently refreshed materialized views for Snowflake clustering keys and Snowflake materialized views.

---

## Team Contributions Overview

| Contributor | Stage / Weeks | Contribution Area | Primary Artifacts & Verified Outputs |
| :--- | :--- | :--- | :--- |
| **Vigneshwar** | Weeks 1–2 | Dataset Generation | [`generate_data.py`](../generate_data.py), [`sensor_readings.csv`](../sensor_readings.csv) (`240` baseline hourly rows) |
| **Vigneshwar** | Weeks 1–2 | Initial Dashboard Visualization | Initial `AtmoSync – Smart Container Monitoring Dashboard` layout (`10` baseline charts, `4` baseline filters) |
| *Unassigned* | Week 3 | Week 3 Dashboard Attribution | No independent Git commit or repository artifact establishes Week 3 dashboard ownership |
| **Sania Maheen** | Weeks 1–2 | Data Engineering & Kafka Streaming | [`data_engineering/`](../data_engineering/) (`ingest.py`, `validate.py`, `producer.py`, `consumer.py`, `kafka_topics.py`, `001_add_constraints_and_indexes.sql`), `public.sensor_readings` |
| **Sania Maheen** | Weeks 1–3 | Analytics Engineering (dbt Core + Python Risk & Mock Arbitrage) | [`dbt_transformations/`](../dbt_transformations/) (`9` models, `2` mock seeds, `104` data tests), [`analytics.py`](../data_engineering/atmosync/analytics.py) |
| **Sania Maheen** | Week 4 | Automation, PostgreSQL Optimization, Alerting, RBAC & Dashboard Extensions | [`automate_dbt.py`](../dbt_transformations/automate_dbt.py), Windows task `AtmoSync_dbt_Automation`, [`optimize_db.py`](../data_engineering/atmosync/optimize_db.py), [`002_optimize_indexes_and_matviews.sql`](../data_engineering/sql/002_optimize_indexes_and_matviews.sql), [`refresh_optimization_matview.sql`](../dbt_transformations/macros/refresh_optimization_matview.sql), [`alerts.py`](../data_engineering/atmosync/alerts.py), [`setup_superset.py`](../dashboard_visualization/setup_superset.py) (`AtmoSync Viewer` & `AtmoSync Analyst`), [`create_dashboard.py`](../dashboard_visualization/create_dashboard.py) (`17` charts, `6` filters), `35` `pytest` tests, [`docs/PROJECT_GUIDE.md`](PROJECT_GUIDE.md) |

---

## 1. Complete Project Explanation

### 1.1 Project Overview and Problem Statement

Perishable agricultural produce (`avocado`, `tomato`, `mango`, `spinach`, `banana`) requires tightly controlled temperature, humidity, and mechanical handling throughout long-distance cold-chain transit. Gradual refrigeration degradation—such as cooling drift of tenths of a degree per hour—can threaten produce quality before arrival at distant destination markets.

**AtmoSync** addresses this problem with a local, end-to-end engineering and analytics stack:

1. Simulates multi-container cold-chain telemetry (`temperature_c`, `humidity_pct`, `vibration_g`), including gradual cooling-system drift on `C002`.
2. Ingests and validates telemetry idempotently into **PostgreSQL 16** via both **batch CSV ingestion** and **Apache Kafka 3.9.0 (KRaft) streaming** with a dead-letter queue (`sensor.readings.dlq`).
3. Transforms PostgreSQL telemetry into modular `staging`, `intermediate`, and `marts` layers using **dbt Core 1.11**, implementing statistical baseline drift detection (`|z-score| >= 2.0`), trailing linear drift slopes (`REGR_SLOPE`), heuristic spoilage-risk scoring, and transparent **MOCK DATA** alternative-market arbitrage comparisons.
4. Automates `dbt seed` → `dbt run` → `dbt test` execution through **Windows Task Scheduler (`AtmoSync_dbt_Automation`)** daily at 09:00 AM IST, optimizes PostgreSQL queries with composite/covering/partial indexes and a concurrently refreshed materialized view (`marts.mv_container_risk_overview`), evaluates deduplicated risk and mock arbitrage alerts (`alerts.py`), and delivers an RBAC-secured **17-chart / 6-filter Apache Superset 4.1.1 dashboard**.

### 1.2 End-to-End Architecture and Data Flow

```text
[Vigneshwar - Weeks 1–2: Dataset Generation]
generate_data.py ──▶ sensor_readings.csv (240 baseline hourly rows, 5 containers)
                            │
          ┌─────────────────┴─────────────────┐
          │ Batch Path                        │ Streaming Path
          ▼                                   ▼
data_engineering.atmosync.ingest    data_engineering.atmosync.producer
          │                          (acks="all", enable.idempotence=True)
          │                                   │ key = container_id
          │                                   ▼
          │                         Apache Kafka 3.9.0 (KRaft)
          │                          ├── sensor.readings (5 partitions)
          │                          └── sensor.readings.dlq (1 partition)
          │                                   │
          │                                   ▼
          │                         data_engineering.atmosync.consumer
          │                          ├── Invalid JSON/Schema ──▶ DLQ
          │                          └── Valid Record ──▶ Postgres + manual commit
          │                                   │
          └─────────────────┬─────────────────┘
                            ▼
[Sania - Weeks 1–4: PostgreSQL 16 Storage & Query Optimization]
atmosync-postgres (PostgreSQL 16) -> public.sensor_readings (245 current rows: 240 CSV + 5 live ticks)
 + 001_add_constraints_and_indexes.sql (uq_sensor_readings_container_timestamp)
 + 002_optimize_indexes_and_matviews.sql (covering + expression indexes)
                            │
                            ▼
[Sania - Weeks 2–4: dbt Core 1.11 + Scheduled Automation (AtmoSync_dbt_Automation Daily 09:00 IST)]
dbt seed (reference):
 ├── mock_commodity_market_profiles (5 mock crop profiles)
 └── mock_rerouting_corridors (5 mock diversion corridors)
staging (view):
 └── staging.stg_sensor_readings (245 rows)
intermediate (views):
 ├── intermediate.int_container_telemetry_enriched (deltas, trailing 6-reading avg)
 ├── intermediate.int_container_baseline_drift (12-reading baseline, z-scores, drift flags)
 └── intermediate.int_container_spoilage_risk (REGR_SLOPE, heuristic ETA, 0-100 risk score)
marts (tables + on-run-end matview):
 ├── marts.dim_containers (5 rows)
 ├── marts.fct_sensor_readings (245 rows + btree + partial anomaly index)
 ├── marts.mart_container_health_summary (5 rows)
 ├── marts.mart_at_risk_containers (5 rows + btree index)
 ├── marts.mart_market_arbitrage (5 rows + btree index)
 └── marts.mv_container_risk_overview (materialized view + unique index, concurrent refresh)
                            │
          ┌─────────────────┴─────────────────┐
          ▼                                   ▼
[Sania - Weeks 3–4: Python Analytics & Alerts]  [Vigneshwar (W1-2) + Sania (W4 RBAC & Extensions)]
analytics.py (100% SQL parity)                  atmosync-superset (Superset 4.1.1)
alerts.py (risk + MOCK DATA arbitrage alerts,    ├── 5 registered marts datasets
 dedup state, JSONL logs, dry-run/reset guard)   ├── 17 charts + 6 native filters
                                                 └── Admin / AtmoSync Analyst (68) / AtmoSync Viewer (35)
```

---

## 2. Dataset Generation & Initial Superset Baseline (Vigneshwar — Weeks 1–2)

### 2.1 Synthetic Dataset (`generate_data.py` & `sensor_readings.csv`)

- **Files:** [`generate_data.py`](../generate_data.py), [`sensor_readings.csv`](../sensor_readings.csv)
- **Schema (`FIELDS`):** `timestamp_utc`, `container_id`, `product`, `route`, `temperature_c`, `humidity_pct`, `vibration_g`.
- **Containers & Profiles (`CONTAINERS`):**

| Container ID | Product | Route | Base Temp (°C) | Base Humidity (%) | Base Vibration (g) | Drift Injected? |
| :--- | :--- | :--- | :---: | :---: | :---: | :---: |
| `C001` | `avocado` | `Pune-Mumbai` | `5.0` | `65.0` | `2.1` | No |
| `C002` | `tomato` | `Nashik-Delhi` | `7.0` | `72.0` | `2.8` | **Yes (`index == 1`)** |
| `C003` | `mango` | `Mumbai-Bengaluru` | `6.0` | `68.0` | `2.4` | No |
| `C004` | `spinach` | `Pune-Hyderabad` | `4.0` | `75.0` | `1.9` | No |
| `C005` | `banana` | `Nagpur-Chennai` | `5.5` | `66.0` | `2.3` | No |

- **Drift Injection:** Using deterministic `random.Random(seed=7)` across `48` hourly steps (`240` data rows from `2026-11-23T17:00:00Z` through `2026-11-25T16:00:00Z`), container `C002` activates linear drift after 55% of transit duration (`hours * 0.55 = 26.4`, starting hour `27`): `temperature += drift * 0.12`, `humidity += drift * 0.17`, pushing `C002` to `10.22 °C` at hour `47`.
- **CLI Default Note:** `generate_data.py` defaults `--output` to `data/sensor_readings.csv`, while the canonical committed dataset sits at [`sensor_readings.csv`](../sensor_readings.csv).

### 2.2 Initial Superset Dashboard Baseline (Weeks 1–2)

Vigneshwar authored the initial **AtmoSync – Smart Container Monitoring Dashboard** (`slug: atmosync-smart-container-monitoring`) in Weeks 1–2 with `10` baseline visualizations (`Total Sensor Readings`, `Active Containers`, `Containers with Statistical Anomalies`, `Average Temperature (°C)`, `Temperature Trend (°C)`, `Humidity Trend (%)`, `Container-wise Temperature Comparison`, `Vibration Analysis by Container`, `Statistical Anomaly Comparison`, and `Container Health Summary`), `4` initial filters (`Container ID`, `Product`, `Route`, `Time Range`), and the top methodology disclaimer.

*(Week 4 dashboard enhancements, historical trend window scoping, RBAC roles, and 7 new spoilage-risk/arbitrage charts implemented by Sania are documented in Section 5 below.)*

---

## 3. Data Engineering, Streaming & PostgreSQL Pipeline (Sania Maheen — Weeks 1–3)

### 3.1 Python Validation & Idempotent Ingestion (`ingest.py`, `validate.py`)

- [`data_engineering/atmosync/config.py`](../data_engineering/atmosync/config.py) — loads PostgreSQL connection settings (`PGHOST`, `PGPORT`, `PGDATABASE`, `PGUSER`, `PGPASSWORD`, or `DATABASE_URL`) and project paths.
- [`data_engineering/atmosync/db.py`](../data_engineering/atmosync/db.py) — opens `psycopg` v3 connections cleanly (`get_connection()`).
- [`data_engineering/atmosync/ingest.py`](../data_engineering/atmosync/ingest.py):
  - Verifies exact CSV header (`EXPECTED_COLUMNS`).
  - Validates rows with Pydantic v2 (`SensorReadingRecord`): normalizes `timestamp_utc` to UTC, rejects `NaN`/`Inf`, enforces finite `Decimal` values (`numeric(6,2)`), checks `0 <= humidity_pct <= 100` and `vibration_g >= 0`.
  - Executes transactional batch inserts with `ON CONFLICT (container_id, timestamp_utc) DO NOTHING RETURNING reading_id`, reporting exact `inserted_rows` vs. `duplicate_rows`.
- [`data_engineering/atmosync/validate.py`](../data_engineering/atmosync/validate.py) — post-load PostgreSQL audit checking total rows, per-container counts, timestamp bounds, NULL counts, duplicate groups, and numeric bounds.

### 3.2 PostgreSQL Schema Hardening (`001_add_constraints_and_indexes.sql`)

- Preserves `sensor_readings_pkey` (`reading_id`), verifies zero duplicate `(container_id, timestamp_utc)` pairs via a pre-check `DO $$` block, and adds:
  - `uq_sensor_readings_container_timestamp`: `UNIQUE (container_id, timestamp_utc)`
  - `idx_sensor_readings_container_ts_desc`: `ON public.sensor_readings (container_id, timestamp_utc DESC)`

### 3.3 Apache Kafka 3.9.0 (KRaft) Producer, Consumer & DLQ (`kafka_topics.py`, `producer.py`, `consumer.py`)

- [`data_engineering/docker-compose.yml`](../data_engineering/docker-compose.yml): Single-node `apache/kafka:3.9.0` KRaft broker/controller (`atmosync-kafka`, `KAFKA_AUTO_CREATE_TOPICS_ENABLE: "false"`, `127.0.0.1:9092`), persistent volume `atmosync_kafka_data`.
- [`data_engineering/atmosync/kafka_topics.py`](../data_engineering/atmosync/kafka_topics.py): Provisions `sensor.readings` (`5` partitions) and `sensor.readings.dlq` (`1` partition).
- [`data_engineering/atmosync/producer.py`](../data_engineering/atmosync/producer.py): Configured with `acks="all"` and `enable.idempotence=True`, keyed by `container_id`, supporting `--mode csv` replay and `--mode live` simulation, with CLI `logging.basicConfig` configured.
- [`data_engineering/atmosync/consumer.py`](../data_engineering/atmosync/consumer.py): Uses `enable.auto.commit=False`, validates messages via Pydantic (`decode_and_validate_message()`), wraps malformed JSON/schema errors via `build_dlq_payload()` to `sensor.readings.dlq`, flushes DLQ, persists valid rows idempotently into PostgreSQL, and executes `consumer.commit(asynchronous=False)` **only after PostgreSQL and DLQ flush succeed**.

---

## 4. Week 2 & Week 3 Analytics: dbt Core & Python Parity (Sania Maheen)

### 4.1 dbt Core Configuration & Seeds (`dbt_transformations/`)

- Isolated virtual environment `.venv-dbt` (`dbt-core==1.11.17`, `dbt-postgres==1.11.0`) invoked via [`run_dbt.py`](../dbt_transformations/run_dbt.py) so `.env` credentials load safely into `profiles.yml` (`env_var()`).
- [`macros/generate_schema_name.sql`](../dbt_transformations/macros/generate_schema_name.sql) routes layers cleanly to schemas `reference`, `staging`, `intermediate`, and `marts`.
- Configurable `vars` in [`dbt_project.yml`](../dbt_transformations/dbt_project.yml):
  - `baseline_window_readings: 12`
  - `slope_window_readings: 12`
  - `drift_zscore_cutoff: 2.0`
  - `accepted_products: ["avocado", "tomato", "mango", "spinach", "banana"]`
- **Mock Reference Seeds (`dbt_transformations/seeds/`):**
  - [`mock_commodity_market_profiles.csv`](../dbt_transformations/seeds/mock_commodity_market_profiles.csv) — safe/critical thermal bands, payload weights (`kg`), mock wholesale rates (`INR/kg`), and `salvage_value_ratio_if_at_risk` (`is_mock_data=true`).
  - [`mock_rerouting_corridors.csv`](../dbt_transformations/seeds/mock_rerouting_corridors.csv) — mock original/alternative market cities, distances (`km`), assumed speed (`km/h`), price multiplier, `reroute_cost_per_km_inr`, and `diversion_handling_fee_inr` (`is_mock_data=true`).

### 4.2 All Nine dbt Models + One Materialized View

| Layer | Schema.Relation | Type | Current Rows | Purpose & Key Logic |
| :--- | :--- | :---: | :---: | :--- |
| **Staging** | `staging.stg_sensor_readings` | `view` | `245` | 1:1 view over `public.sensor_readings`; UTC date/hour buckets and split `origin_city` / `destination_city`. |
| **Intermediate** | `intermediate.int_container_telemetry_enriched` | `view` | `245` | Per-container chronological `reading_seq_num`, 1h deltas, trailing 6-reading moving averages. |
| **Intermediate** | `intermediate.int_container_baseline_drift` | `view` | `245` | Initial `12`-reading baseline mean/`STDDEV_SAMP`, `NULLIF(stddev, 0)`-safe z-scores, `is_statistical_drift_anomaly` (`\|z\| >= 2.0` heuristic). |
| **Intermediate** | `intermediate.int_container_spoilage_risk` | `view` | `5` | Joins mock thermal limits, computes trailing 12-reading PostgreSQL `REGR_SLOPE` (`temp_slope_c_per_hr`), heuristic `estimated_hours_to_critical_temp`, composite `spoilage_risk_score` (`0–100`), `risk_status` (`NORMAL`/`WATCH`/`HIGH_RISK`), and `risk_reason`. |
| **Marts** | `marts.dim_containers` | `table` | `5` | One descriptive dimension row per container (`C001`–`C005`). |
| **Marts** | `marts.fct_sensor_readings` | `table` | `245` | Grain `(container_id, timestamp_utc)` fact table with B-tree index (`container_id, timestamp_utc DESC`) + partial anomaly index. |
| **Marts** | `marts.mart_container_health_summary` | `table` | `5` | Per-container telemetry aggregates, baseline drift, latest z-score, peak `\|z\|`, and anomaly counts. |
| **Marts** | `marts.mart_at_risk_containers` | `table` | `5` | Combines `int_container_spoilage_risk` and `mart_container_health_summary` with B-tree index (`risk_status, spoilage_risk_score DESC`). |
| **Marts** | `marts.mart_market_arbitrage` | `table` | `5` | Transparent **MOCK DATA** alternative-market revenue, rerouting cost, net benefit, and `rerouting_feasibility` (`RECOMMENDED`/`MONITOR`/`NOT_NEEDED`) with B-tree index. |
| **MatView** | `marts.mv_container_risk_overview` | `materialized view` | `5` | Pre-joined risk + arbitrage overview with unique index `ux_mv_container_risk_container_id`, refreshed concurrently on `dbt run`/`build`. |

### 4.3 Spoilage-Risk Heuristics, Mock Arbitrage & Python/SQL Parity (`analytics.py`)

- **Spoilage-Risk Heuristic (`assess_container_risk` & `int_container_spoilage_risk`):**
  - **Composite Score (`0–100`):** `MIN(40, |temp_z| * 8) + MIN(20, |hum_z| * 5) + band_pts (25 critical / 12.5 > safe_max / 0 safe) + MIN(15, (anomaly_count / total) * 25 + MAX(0, slope * 40))`.
  - **Heuristic `estimated_hours_to_critical_temp`:** Linear projection `MIN((critical_temp_c - latest_temp_c) / temp_slope_c_per_hr, 168.0)` when `temp_slope_c_per_hr >= 0.02 °C/hr` (or `0.0` if already `>= critical_temp_c`; `None` when cooling/stable). **Methodological Disclaimer:** This is a linear statistical/thermal-drift heuristic, **not** a biologically validated shelf-life prediction.
- **Mock Market Arbitrage (`evaluate_arbitrage` & `mart_market_arbitrage`):**
  - `Base Value = standard_payload_kg * orig_market_price_inr_per_kg`
  - `Original Market Revenue = Base Value * preservation_factor` (`salvage_value_ratio_if_at_risk` if `HIGH_RISK`, `0.85` if `WATCH`, `1.00` if `NORMAL`)
  - `Alternative Market Revenue = Base Value * alternative_market_price_multiplier`
  - `Additional Rerouting Cost = (alternative_distance_km * reroute_cost_per_km_inr) + diversion_handling_fee_inr`
  - **`Net Potential Benefit = Alternative Market Revenue − Original Market Revenue − Additional Rerouting Cost`**
  - All financial outputs carry `is_mock_data = true` and **`MOCK DATA`** disclaimers.
- **Python / PostgreSQL Parity & Dataset State Difference (`240` CSV vs. `245` DB):**
  - Python `analytics.py` rounds with `ROUND_HALF_UP` to match PostgreSQL `NUMERIC` arithmetic (`test_python_and_postgresql_marts_exact_parity`).
  - On the `240`-row historical CSV (`latest = 2026-11-25T16:00:00Z`), `C002` ends at `10.22 °C` (`HIGH_RISK`, `score=87.99`, preservation factor `0.50`) -> mock arbitrage benefit `₹303,280.00` (`RECOMMENDED`).
  - On the live `245`-row PostgreSQL table (including the `5` Kafka readings inserted `2026-12-08T20:53:52Z`), `C002`'s latest reading is `6.94 °C` (`WATCH` due to `19/49` historical anomalies, `score=17.90`, preservation factor `0.85`) -> mock arbitrage benefit `₹51,280.00` (`MONITOR`), while `C001` is `WATCH` (`₹231,730.00`, `MONITOR`) and `C003`/`C004`/`C005` are `NORMAL` (`NOT_NEEDED`).

### 4.4 Breakdown of 104 dbt Data Tests

Running `dbt test` evaluates **`104` data tests** (plus `1` `on-run-end` hook = `TOTAL=105`):
- **Schema tests (`99`):** `source: atmosync_raw` (`9`), `mock_commodity_market_profiles` (`7`), `mock_rerouting_corridors` (`6`), `stg_sensor_readings` (`11`), `int_container_telemetry_enriched` (`6`), `int_container_baseline_drift` (`7`), `int_container_spoilage_risk` (`8`), `dim_containers` (`7`), `fct_sensor_readings` (`10`), `mart_container_health_summary` (`7`), `mart_at_risk_containers` (`11`), `mart_market_arbitrage` (`10`).
- **Singular SQL tests (`5`):**
  1. [`assert_no_future_timestamps.sql`](../dbt_transformations/tests/assert_no_future_timestamps.sql) — ERROR on future timestamps (`> NOW() + 5m`).
  2. [`assert_hourly_reading_continuity_per_container.sql`](../dbt_transformations/tests/assert_hourly_reading_continuity_per_container.sql) — **WARN** when `hours_since_prev_reading > 1.0`. Currently produces **`WARN 5`** (`5` containers jumping from `2026-11-25T16:00Z` to `2026-12-08T20:53Z` due to the simulated live Kafka ticks).
  3. [`assert_spoilage_risk_invariants.sql`](../dbt_transformations/tests/assert_spoilage_risk_invariants.sql) — ERROR if score outside `[0, 100]` or status/`is_at_risk` mismatch.
  4. [`assert_arbitrage_net_benefit_formula.sql`](../dbt_transformations/tests/assert_arbitrage_net_benefit_formula.sql) — ERROR if SQL arbitrage arithmetic diverges.
  5. [`assert_arbitrage_feasibility_and_mock_labels.sql`](../dbt_transformations/tests/assert_arbitrage_feasibility_and_mock_labels.sql) — ERROR if `is_mock_data` is false or feasibility disagrees with `(risk_status, net_benefit)`.
- **Latest Verified Result:** **`Done. PASS=104 WARN=1 ERROR=0 SKIP=0 NO-OP=0 TOTAL=105`** (`103` data tests pass + `1` passing `on-run-end` hook + `1` expected `WARN` = `104 PASS, 1 WARN, 0 ERROR`).

---

## 5. Week 4 Implementations: Optimization, Automation, Alerting & Superset (Sania Maheen)

### 5.1 PostgreSQL 16 Optimization Instead of Snowflake Clustering

Because AtmoSync runs on PostgreSQL 16 rather than Snowflake, Snowflake clustering keys and Snowflake materialized views are replaced by:

1. **Raw Telemetry Indexes ([`002_optimize_indexes_and_matviews.sql`](../data_engineering/sql/002_optimize_indexes_and_matviews.sql)):**
   - Covering B-tree index `idx_sensor_readings_ts_container_cover` on `(timestamp_utc DESC, container_id) INCLUDE (temperature_c, humidity_pct, vibration_g)` enabling `Index Only Scan`.
   - Expression index `idx_sensor_readings_product_lower_ts` on `(LOWER(TRIM(product)), container_id, timestamp_utc DESC)`.
2. **Persistent dbt Mart Indexes & Partial Index:**
   - Native dbt `indexes=` B-tree configs in [`fct_sensor_readings.sql`](../dbt_transformations/models/marts/fct_sensor_readings.sql), [`mart_at_risk_containers.sql`](../dbt_transformations/models/marts/mart_at_risk_containers.sql), and [`mart_market_arbitrage.sql`](../dbt_transformations/models/marts/mart_market_arbitrage.sql) so indexes survive repeated `dbt run` rebuilds.
   - Partial index `idx_fct_sensor_anomaly_true` (`WHERE is_statistical_drift_anomaly IS TRUE`) via `fct_sensor_readings` `post_hook`.
3. **Concurrently Refreshed Materialized View (`marts.mv_container_risk_overview`):**
   - Created by `002_optimize_indexes_and_matviews.sql` with unique index `ux_mv_container_risk_container_id`.
   - Automatically preserved and updated via `dbt_project.yml` `on-run-end` calling [`refresh_optimization_matview.sql`](../dbt_transformations/macros/refresh_optimization_matview.sql) (`REFRESH MATERIALIZED VIEW CONCURRENTLY` + `ANALYZE`).
4. **Benchmark Utility ([`optimize_db.py`](../data_engineering/atmosync/optimize_db.py)):**
   - `EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON)` comparison measured `0.122 ms` (`Index Only Scan`) vs. `0.304 ms` (`Seq Scan` forced) on `public.sensor_readings`, and `0.016 ms` on `marts.mv_container_risk_overview`.

### 5.2 Automated dbt Execution & Windows Task Scheduler (`AtmoSync_dbt_Automation`)

- **Runner Script ([`automate_dbt.py`](../dbt_transformations/automate_dbt.py)):** Executes `seed` → `run` → `test` via `run_dbt.py`, captures stdout/stderr to [`automation.log`](../dbt_transformations/logs/automation.log), writes JSON telemetry to [`last_automation_run.json`](../dbt_transformations/logs/last_automation_run.json), and aborts with exit code `1` on step failure.
- **Registered Scheduled Task:** `\AtmoSync_dbt_Automation` in Windows Task Scheduler:
  - **Schedule:** Daily at `09:00:00` local time (`India Standard Time`, UTC+05:30).
  - **Principal:** Least-privileged `UserId: sania`, `LogonType: Interactive`, `RunLevel: Limited` (no Administrator elevation).
  - **Executable & Working Directory:** `C:\Users\sania\Documents\Atmosync-un\.venv-dbt\Scripts\python.exe C:\Users\sania\Documents\Atmosync-un\dbt_transformations\automate_dbt.py` with `WorkingDirectory = C:\Users\sania\Documents\Atmosync-un`.
  - **Execution Verification:** Manually triggered via `schtasks /Run /TN AtmoSync_dbt_Automation` (`2026-12-12 22:02:13` local / `16:32:15Z` UTC); completed with **`LastTaskResult: 0`**, `overall_status: "SUCCESS"` (`seed` `8.72s`, `run` `9.06s`, `test` `10.18s`).
  - **Operational Requirements:** Docker Desktop / PostgreSQL (`atmosync-postgres` on `127.0.0.1:5432`) must be running before execution, and the Windows machine must be powered on with user `sania` signed in (`StartWhenAvailable` executes missed runs upon next interactive sign-in).

### 5.3 Risk & Mock Arbitrage Alerting (`alerts.py`)

- **Triggers ([`data_engineering/atmosync/alerts.py`](../data_engineering/atmosync/alerts.py)):**
  - **Risk Alerts (`ALERT_ENABLE_RISK=true`):** Triggers on `HIGH_RISK`, `spoilage_risk_score >= ALERT_MIN_RISK_SCORE` (`50.0`), `estimated_hours_to_critical_temp <= ALERT_MAX_HOURS_TO_CRITICAL` (`24.0`), `|latest_temp_zscore| >= ALERT_MIN_ABS_ZSCORE` (`2.0`), or `WATCH` if `ALERT_ALLOW_WATCH=true`.
  - **Arbitrage Alerts (`ALERT_ENABLE_ARBITRAGE=true`):** Evaluates `ArbitrageEvaluation` records from `analytics.analyze_fleet(records)`, triggering when `container_id` and `alternative_destination` are non-empty, financials are finite/non-negative, `rerouting_feasibility` is in `ALERT_ELIGIBLE_FEASIBILITIES` (`RECOMMENDED,MONITOR`), and `net_potential_benefit_inr > 0` & `>= ALERT_MIN_ARBITRAGE_BENEFIT_INR` (`25000.0`). Financial outputs are explicitly tagged **`MOCK DATA`**.
- **Independent Deduplication & Separate Counters:**
  - Risk state is keyed by `item.container_id` (`"{cid}|{risk_status}|{ts}"`); arbitrage state is keyed by `f"arbitrage:{arb.container_id}"` (`"ARBITRAGE|{cid}|{orig}->{alt}|{feasibility}|{net:.2f}"`). Risk and arbitrage alerts never suppress one another.
  - `AlertRunSummary` exposes `suppressed_risk_duplicates`, `suppressed_arbitrage_duplicates`, and `suppressed_duplicates` (equal to their sum), and CLI output prints `(Risk alerts suppressed=..., Arbitrage alerts suppressed=...)`.
- **Dry-Run, Reset & State Hardening:**
  - `--dry-run` skips JSONL appends (`alerts.jsonl`), skips updating `alert_state.json`, skips Slack/SMTP dispatch, and prevents `--reset-state` from deleting `alert_state.json` (printing a warning instead).
  - `_load_state()` safely returns `{}` without modifying or deleting files on missing, empty, invalid JSON, or non-dictionary JSON files; CLI configures logging cleanly without duplicate handlers.
- **Slack & SMTP Integration Status:** `dispatch_slack_alert()` and `dispatch_email_alert()` are implemented and unit-tested using `unittest.mock` (`test_alerts_and_automation.py`). **Real external delivery has not been verified** because live Slack webhook and SMTP credentials are not configured in local `.env`.

### 5.4 Superset Week 4 Extensions & RBAC (`create_dashboard.py`, `setup_superset.py`)

- **All `17` Verified Charts ([`create_dashboard.py`](../dashboard_visualization/create_dashboard.py)):**
  - *KPI Row 1 (`4`):* `Total Sensor Readings` (`245`), `Active Containers` (`5`), `Average Temperature (°C)` (`5.61`), `Average Humidity (%)` (`69.02`).
  - *KPI Row 2 (`3`):* `Containers with Statistical Anomalies` (`3`), `At-Risk Containers` (`2` in `WATCH`), `Total Arbitrage Opportunity (Mock INR)` (`283,010`).
  - *Trend Charts (`2`):* `Temperature Trend (°C)`, `Humidity Trend (%)` — both explicitly filtered to `HISTORICAL_TREND_WINDOW = "2026-11-23T00:00:00 : 2026-11-26T00:00:00"` so the 5 Dec 8 Kafka ticks preserve 48-hour chart readability without altering the `245`-row database/KPIs.
  - *Comparison Bar Charts (`4`):* `Container-wise Temperature Comparison`, `Vibration Analysis by Container`, `Container-wise Spoilage Risk Score`, `Statistical Anomaly Comparison`.
  - *Arbitrage Bar & Tables (`4`):* `Market Revenue vs. Rerouting Cost (Mock INR)`, `Container Health Summary`, `At-Risk Containers & Spoilage Indicators`, `Market Arbitrage & Rerouting Opportunities (Mock Data)`.
- **All `6` Native Filters:** `Container ID` (all `17` charts), `Commodity (Product)` (`9` charts), `Destination` (`6` charts), `Route` (`6` charts), `Risk Status` (`6` charts), and `Time Range` (`8` `fct_sensor_readings` charts).
- **Superset RBAC ([`setup_superset.py`](../dashboard_visualization/setup_superset.py)):**
  - `Admin`: Full administrative access.
  - **`AtmoSync Viewer` (`35` permissions):** `30` read-only permissions from `VIEWER_READ_ONLY_PERMISSIONS` (`Home`/`Dashboards` menus, `Dashboard`/`Chart`/`Dataset` read, `can_dashboard`/`can_slice`/`can_explore_json`, `Api`/`Datasource` query/read, `DashboardFilterStateRestApi` `can_read`+`can_write`, `DashboardPermalinkRestApi`, `KV`, `CssTemplate`, `Tag`, `DynamicPlugin`, `AsyncEventsRestApi`, `AvailableDomains`, `SecurityRestApi`, `can_userinfo` on `UserDBModelView`, `can_log`) + `5` explicit `datasource_access` permissions on the `5` `marts` tables. `--verify-only` checks against `FORBIDDEN_VIEWER_PERMISSIONS` (`Database`, `SQLLab`, `SavedQuery`, `UserDBModelView` management, `all_datasource_access`, `all_database_access`, etc.).
  - **`AtmoSync Analyst` (`68` permissions):** All `30` base read-only permissions + `32` `ANALYST_EXTRA_PERMISSIONS` (`Charts`/`Datasets` menus, `can_write`/`can_export` on `Dashboard`/`Chart`, `can_csv`/`can_explore` on `Superset`, `Explore` & `Datasource` metadata/samples, `can_read` on `Database`, and `SQLLab`/`SavedQuery` permissions) + `schema_access` on `[AtmoSync PostgreSQL].[marts]` + `5` `marts` `datasource_access` permissions.

---

## 6. Windows Execution Runbook & Verification Commands

Run from `C:\Users\sania\Documents\Atmosync-un` after creating `.env` from [`.env.example`](../.env.example):

```powershell
# 1. Ensure core Docker services are up (PostgreSQL + Kafka KRaft + Superset)
docker compose --env-file .env -f data_engineering/docker-compose.yml up -d --wait
docker compose --env-file .env -f dashboard_visualization/docker-compose.superset.yml up -d --wait

# 2. Verify Python test suite (35 unit + integration + RBAC/dashboard spec tests)
.\.venv\Scripts\python.exe -m pytest -v

# 3. Verify PostgreSQL row count & schema invariants (245 rows)
.\.venv\Scripts\python.exe -m data_engineering.atmosync.validate

# 4. Run dbt seed -> run -> test manually or via Windows Task Scheduler
.\.venv-dbt\Scripts\python.exe dbt_transformations\automate_dbt.py
schtasks /Run /TN AtmoSync_dbt_Automation
schtasks /Query /TN AtmoSync_dbt_Automation /FO LIST /V

# 5. Apply/benchmark PostgreSQL indexes & materialized view
.\.venv\Scripts\python.exe -m data_engineering.atmosync.optimize_db --apply --benchmark

# 6. Safe alert evaluation dry runs (PostgreSQL & CSV)
.\.venv\Scripts\python.exe -m data_engineering.atmosync.alerts --source db --dry-run
.\.venv\Scripts\python.exe -m data_engineering.atmosync.alerts --source csv --csv sensor_readings.csv --dry-run

# 7. Sync/verify Superset datasets, RBAC roles, and 17-chart dashboard
.\.venv\Scripts\python.exe dashboard_visualization\setup_superset.py --pg-host host.docker.internal --verify-only
.\.venv\Scripts\python.exe dashboard_visualization\create_dashboard.py
```

---

## 7. Read-Only Verification Queries & Troubleshooting

```powershell
# Inspect current PostgreSQL row count and per-container latest readings
docker exec -i atmosync-postgres psql -U atmosync_user -d atmosync_db -c "
SELECT container_id, COUNT(*) AS rows, MIN(timestamp_utc) AS min_ts, MAX(timestamp_utc) AS max_ts
FROM public.sensor_readings
GROUP BY container_id
ORDER BY container_id;
"

# Inspect marts.mart_at_risk_containers and marts.mart_market_arbitrage
docker exec -i atmosync-postgres psql -U atmosync_user -d atmosync_db -c "
SELECT r.container_id, r.risk_status, r.spoilage_risk_score,
       a.alternative_destination, a.net_potential_benefit_inr, a.rerouting_feasibility, a.is_mock_data
FROM marts.mart_at_risk_containers AS r
JOIN marts.mart_market_arbitrage AS a USING (container_id)
ORDER BY r.spoilage_risk_score DESC;
"
```

| Symptom | Cause | Resolution |
| :--- | :--- | :--- |
| **`dbt` reports missing `PGUSER` / `PGPASSWORD`** | Invoking `dbt.exe` directly without `.env` loaded | Run via `.\.venv-dbt\Scripts\python.exe dbt_transformations\run_dbt.py` or `automate_dbt.py` |
| **`assert_hourly_reading_continuity_per_container` emits `WARN 5`** | Expected multi-day gap between Nov 23–25 CSV rows and Dec 8 Kafka live ticks | Non-blocking `severity: warn` check (`ERROR=0`) |
| **CSV arbitrage (`₹303,280`) differs from PostgreSQL (`₹51,280`) on `C002`** | Expected input change: Dec 8 Kafka tick (`6.94 °C`) shifted `C002` from `HIGH_RISK` (`0.50` salvage) to `WATCH` (`0.85` preservation) | Both sources satisfy exact Python/SQL parity |
| **External notifications show `disabled (...)`** | Optional `ALERT_SLACK_WEBHOOK_URL` / `ALERT_SMTP_*` vars are not set in `.env` | Configure real credentials in local `.env` before running `--send-external` |

---

## 8. Limitations and Mentor Review Notes

1. **Synthetic Dataset & No Physical Sensors:** All telemetry is generated synthetically (`generate_data.py` + simulated Kafka ticks); no physical cold-chain IoT hardware is attached.
2. **Heuristic Detection != Confirmed Biological Spoilage:** Statistical z-score flags (`|z| >= 2.0`), `spoilage_risk_score`, and linear `estimated_hours_to_critical_temp` are software heuristics rather than validated shelf-life predictions.
3. **Mock Financial & Route Data:** Commodity prices, weights, salvage factors, distances, and diversion costs in `dbt_transformations/seeds/` are clearly flagged `MOCK DATA` assumptions.
4. **Live Slack/Email Delivery Unverified:** Dispatch functions are implemented and tested via `unittest.mock`, while real external HTTP/SMTP delivery cannot be claimed until live credentials are configured and tested.
5. **Local Windows Task Scheduler Constraints:** `AtmoSync_dbt_Automation` (`Daily 09:00 AM IST`) requires Windows powered on, user `sania` signed in (`Interactive` logon), and `atmosync-postgres` running.
6. **Dashboard Normalization Scope & SQLite Superset Footprint:** `Container ID` filters all `17` charts, while `Commodity`, `Destination`, `Route`, `Risk Status`, and `Time Range` scope their respective datasets; Superset metadata uses local SQLite (`atmosync_superset_home`).
