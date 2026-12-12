# AtmoSync – Micro-Climate Arbitrage Analytics

Smart agricultural cold-chain container telemetry, heuristic spoilage-risk analytics, and mock alternative-market arbitrage platform powered by Python 3.12, Apache Kafka 3.9.0 (KRaft), PostgreSQL 16, dbt Core 1.11, and Apache Superset 4.1.1.

> **Database Architecture (PostgreSQL 16 Instead of Snowflake):** AtmoSync uses **PostgreSQL 16** (managed via DBeaver / `psql`) as the operational store and transformation warehouse instead of Snowflake, replacing Snowflake clustering keys and Snowflake materialized views with native PostgreSQL covering/expression/partial indexes and concurrently refreshed materialized views.
>
> **Complete Technical Reference:** For a comprehensive end-to-end guide covering Weeks 1–4, all dbt models and tests, Superset charts and RBAC permissions, setup commands, SQL verification queries, and mentor demonstration Q&A, see [docs/PROJECT_GUIDE.md](docs/PROJECT_GUIDE.md).

## Problem Statement and Project Objective

Monitoring environmental conditions during agricultural cold-chain transportation is critical because gradual cooling drift, humidity swings, or excessive transit vibration can degrade perishable produce before arrival. AtmoSync addresses this by providing an end-to-end data engineering and analytics pipeline that ingests, validates, streams, transforms, optimizes, alerts on, and visualizes container telemetry (`temperature_c`, `humidity_pct`, `vibration_g`) across shipping routes.

The pipeline combines idempotent batch CSV loading and real-time Apache Kafka (KRaft) streaming into PostgreSQL, dbt Core analytics models for statistical baseline drift detection (`|z-score| >= 2.0`), heuristic spoilage-risk scoring, and transparent **MOCK DATA** alternative-market arbitrage comparison, plus scheduled Windows Task Scheduler automation, deduplicated alerting, and an RBAC-secured Apache Superset dashboard.

## Prerequisites

- **Operating System:** Windows 10 / 11
- **Python:** Python 3.12 (separate `.venv` for ingestion/Kafka/analytics/alerts and `.venv-dbt` for dbt Core)
- **Version Control:** Git
- **Container Runtime:** Docker Desktop with WSL2 backend
- **Database Client (optional):** DBeaver Community
- **Running Core Services:** Existing PostgreSQL 16 (`atmosync-postgres` on `127.0.0.1:5432`) and Apache Kafka (`data_engineering/docker-compose.yml`, KRaft mode on `127.0.0.1:9092`)
- **BI Platform:** Apache Superset (`dashboard_visualization/docker-compose.superset.yml` on `127.0.0.1:8088`)

## Project Structure

- `generate_data.py` — Synthetic telemetry generator for 5 refrigerated containers (`C001`–`C005`).
- `sensor_readings.csv` — Baseline 240-row hourly telemetry dataset (`48` hours × `5` containers).
- `requirements.txt`, `requirements-dbt.txt` — Python dependencies for `.venv` and isolated `.venv-dbt`.
- `.env.example` — Safe environment configuration template (PostgreSQL, Kafka, Superset, RBAC, Alerting thresholds/placeholders).
- `data_engineering/` — Data ingestion, PostgreSQL schema/optimization, Kafka streaming, analytics, alerts, and Python test suite:
  - `data_engineering/sql/001_add_constraints_and_indexes.sql`, `002_optimize_indexes_and_matviews.sql` — Non-destructive unique constraint, covering/expression indexes, and PostgreSQL materialized view `marts.mv_container_risk_overview`.
  - `data_engineering/atmosync/config.py`, `db.py` — Environment configuration loader (`.env` / `PG*` / `DATABASE_URL`) and PostgreSQL connection helper.
  - `data_engineering/atmosync/ingest.py`, `validate.py` — Strict CSV schema/type validator, idempotent `ON CONFLICT DO NOTHING` loader, and post-ingestion checks.
  - `data_engineering/atmosync/kafka_config.py`, `kafka_topics.py`, `producer.py`, `consumer.py` — Kafka configuration, topic provisioning, independent producer, and DLQ-enabled consumer committing offsets only after DB success.
  - `data_engineering/atmosync/analytics.py`, `alerts.py`, `optimize_db.py` — Container spoilage-risk heuristic engine, transparent mock arbitrage calculator, deduplicated risk + arbitrage alert runner (with Slack/SMTP dispatchers), and PostgreSQL `EXPLAIN ANALYZE` optimization utility.
  - `data_engineering/docker-compose.yml` — Standalone Apache Kafka `3.9.0` (KRaft mode, no ZooKeeper) container definition.
  - `data_engineering/tests/` — `pytest` suites (`test_ingestion.py`, `test_kafka_pipeline.py`, `test_analytics_and_arbitrage.py`, `test_alerts_and_automation.py`, `test_superset_scripts.py` — `35` tests total).
- `dbt_transformations/` — dbt Core transformation project:
  - `seeds/` — `mock_commodity_market_profiles.csv`, `mock_rerouting_corridors.csv`, `_seeds.yml`.
  - `models/staging/` — `stg_sensor_readings.sql`, `_sources.yml`, `_stg_models.yml`.
  - `models/intermediate/` — `int_container_telemetry_enriched.sql`, `int_container_baseline_drift.sql`, `int_container_spoilage_risk.sql`, `_int_models.yml`.
  - `models/marts/` — `dim_containers.sql`, `fct_sensor_readings.sql`, `mart_container_health_summary.sql`, `mart_at_risk_containers.sql`, `mart_market_arbitrage.sql`, `_marts_models.yml`.
  - `macros/` — `generate_schema_name.sql`, `test_unique_combination.sql`, `refresh_optimization_matview.sql`.
  - `tests/` — `assert_no_future_timestamps.sql`, `assert_hourly_reading_continuity_per_container.sql`, `assert_spoilage_risk_invariants.sql`, `assert_arbitrage_net_benefit_formula.sql`, `assert_arbitrage_feasibility_and_mock_labels.sql`.
  - `run_dbt.py`, `automate_dbt.py`, `dbt_project.yml`, `profiles.yml` — `.env`-aware dbt runner and scheduled `seed` → `run` → `test` orchestrator (`9` models, `104` data tests).
- `dashboard_visualization/` — Single-container Apache Superset `4.1.1` deployment (`Dockerfile.superset`, `docker-compose.superset.yml`, `superset_config.py`, `setup_superset.py`, `create_dashboard.py`).
- `docs/` — Comprehensive technical reference ([`docs/PROJECT_GUIDE.md`](docs/PROJECT_GUIDE.md)).
- `screenshots/` — Architecture, Superset baseline & Week 3–4 arbitrage dashboard captures, RBAC, PostgreSQL, dbt, and Kafka screenshots.

## Project Screenshots & Demonstration

### 1. System Architecture (Baseline)
![AtmoSync Architecture](screenshots/01_architecture.png)
*End-to-end telemetry architecture connecting Python ingestion and Apache Kafka (KRaft) streaming to PostgreSQL 16, dbt Core transformations, and Apache Superset.*

### 2. Initial Week 1–2 Apache Superset Dashboard & Telemetry Captures
![Apache Superset Dashboard Overview](screenshots/02_superset_dashboard.png)
*Initial Week 1–2 `AtmoSync – Smart Container Monitoring Dashboard` showing baseline `240` readings across `5` active containers (`4` KPIs, `10` initial charts, `4` filters).*

![Temperature Trend Chart](screenshots/03_temperature_trend.png)
*Baseline hourly temperature trend (`°C`) across `C001`–`C005` showing `C002` (`tomato`, `Nashik-Delhi`) drifting upward to `10.22 °C`.*

![Humidity Trend Chart](screenshots/09_humidity_trend.png)
*Baseline hourly relative humidity (`%`) comparison across all five refrigerated shipping containers.*

![Container-wise Temperature Comparison](screenshots/10_container_temperature_comparison.png)
*Baseline average temperature (`°C`) per container, highlighting elevated mean temperature on `C002` (`7.64 °C`).*

![Vibration Analysis by Container](screenshots/11_vibration_analysis.png)
*Baseline average and maximum vibration (`g`) across `C001`–`C005`.*

### 3. Statistical Anomaly Analysis & Container Health Summary (Baseline)
![Statistical Anomaly Comparison](screenshots/04_statistical_anomaly_analysis.png)
*Counts of readings exceeding `|z-score| >= 2.0` relative to each container's initial 12-reading baseline (`C002`: `19`, `C001`: `7`, `C004`: `3`). Statistical drift indicators only — not confirmed biological spoilage.*

![Container Health Summary Overview](screenshots/05a_container_health_summary_overview.png)
*Baseline `marts.mart_container_health_summary` table view showing container metadata (`product`, `route`), `total_readings` (`48` each), and latest telemetry.*

![Container Health Summary Drift & Anomalies](screenshots/05_container_health_summary.png)
*Baseline `marts.mart_container_health_summary` drift columns showing `baseline_avg_temp_c`, `latest_temp_drift_c`, `latest_humidity_drift_pct`, `latest_temp_zscore`, and `statistical_drift_anomaly_count`.*

### 4. PostgreSQL, dbt Core & Apache Kafka Verification
![PostgreSQL sensor_readings Table](screenshots/06_postgresql_sensor_readings.png)
*Baseline PostgreSQL 16 `public.sensor_readings` schema, `UNIQUE(container_id, timestamp_utc)` constraint, `240` initial rows, and sample telemetry records.*

![dbt Models and Tests](screenshots/07_dbt_models_and_tests.png)
*Week 2 dbt Core 1.11 model inventory (`staging`, `intermediate`, `marts`), `58/58` baseline data tests, and `marts.mart_container_health_summary` query output.*

![Kafka Pipeline and Topics](screenshots/08_kafka_pipeline_topics.png)
*Apache Kafka 3.9.0 (KRaft) topic partitions (`sensor.readings` 5 partitions, `sensor.readings.dlq` 1 partition), consumer group offsets, and `data_engineering.atmosync.validate` output.*

![PostgreSQL 245 Validated Readings](screenshots/17_postgresql_245_readings.png)
*Current PostgreSQL 16 state showing `245` validated readings across `5` containers (`49` each: `240` baseline CSV rows + `5` live Kafka ticks from December 8, 2026).*

![Kafka Producer and Consumer Replay](screenshots/18_kafka_producer_consumer.png)
*Idempotent Kafka CSV replay confirming `consumed=245`, `valid=245`, `inserted=0`, `skipped_duplicates=245`, `dlq=0`, and `committed_batches=5`.*

### 5. Week 3–4 Arbitrage Dashboard, Trend Fixes & RBAC
![Final Extended Superset Dashboard](screenshots/12_final_superset_dashboard.png)
*Final `AtmoSync – Smart Container Monitoring Dashboard` displaying all `17` charts, `6` native filters, methodology disclaimer, spoilage-risk indicators, and mock arbitrage analysis.*

![Dashboard 7 KPI Cards (245 Readings)](screenshots/13_dashboard_kpis_245_readings.png)
*Current dashboard KPI cards reflecting all `245` PostgreSQL readings (`5` active containers, `5.61 °C` avg temperature, `69.02%` avg humidity, `3` anomaly containers, `2` at-risk `WATCH` containers, `283,010` Mock INR total arbitrage opportunity).*

![Corrected Temperature Trend](screenshots/23_temperature_trend_corrected.png)
*Corrected `Temperature Trend (°C)` scoped to `2026-11-23T00:00:00 : 2026-11-26T00:00:00` so the 5 December 8 Kafka readings do not compress the 48-hour historical hourly markers.*

![Corrected Humidity Trend](screenshots/24_humidity_trend_corrected.png)
*Corrected `Humidity Trend (%)` scoped to the November 23–25, 2026 historical hourly window.*

![Container-wise Spoilage Risk Score](screenshots/14_spoilage_risk_score_chart.png)
*Composite heuristic `spoilage_risk_score` (`0–100`) per container across all `245` readings.*

![At-Risk Containers and Spoilage Indicators](screenshots/15_at_risk_containers_table.png)
*`marts.mart_at_risk_containers` scorecard showing `risk_status`, `spoilage_risk_score`, `temp_slope_c_per_hr`, `estimated_hours_to_critical_temp`, and `risk_reason`.*

![Market Arbitrage and Rerouting Opportunities (Mock Data)](screenshots/16_market_arbitrage_opportunities.png)
*`marts.mart_market_arbitrage` comparison table displaying original vs. mock alternative destinations, distances, travel time, net potential benefit (Mock INR), and rerouting feasibility.*

![Superset RBAC Roles](screenshots/22_superset_rbac_roles.png)
*Apache Superset roles listing `Admin`, strict read-only `AtmoSync Viewer`, and marts-scoped `AtmoSync Analyst`.*

*(Note: Historical captures `screenshots/19_dbt_9_models_99_tests.png` and `screenshots/20_pytest_25_passed.png` are outdated relative to the current `104` dbt data tests and `35` pytest tests and are omitted from current evidence. `screenshots/21_alert_execution_deduplication.png` remains valid historical evidence of risk-alert execution, JSONL logging, and duplicate suppression, though it predates Week 4 arbitrage-alerting, separate risk/arbitrage suppression counters, and `--dry-run --reset-state` safety improvements. None of the retained captures expose credentials.)*

## Setup (Python 3.12)

1. Create and activate the Python 3.12 virtual environment:

   ```powershell
   py -3.12 -m venv .venv
   .\.venv\Scripts\Activate.ps1
   pip install -r requirements.txt
   ```

2. Configure database credentials locally (never commit `.env`):

   ```powershell
   Copy-Item .env.example .env
   ```

   Edit `.env` with your local `PGHOST`, `PGPORT`, `PGDATABASE`, `PGUSER`, and `PGPASSWORD` (or `DATABASE_URL`) for the existing `atmosync-postgres` instance (`127.0.0.1:5432`, `atmosync_db`, `atmosync_user`).

3. Apply the non-destructive schema constraints and time-series index (if not already applied):

   ```powershell
   Get-Content data_engineering\sql\001_add_constraints_and_indexes.sql -Raw | docker exec -i atmosync-postgres psql -v ON_ERROR_STOP=1 -U atmosync_user -d atmosync_db
   ```

## Usage

### Ingest CSV Data

Validates all 7 columns (`timestamp_utc`, `container_id`, `product`, `route`, `temperature_c`, `humidity_pct`, `vibration_g`), normalizes timestamps to UTC, rejects invalid rows, and inserts into `public.sensor_readings` with `ON CONFLICT (container_id, timestamp_utc) DO NOTHING`:

```powershell
.\.venv\Scripts\python.exe -m data_engineering.atmosync.ingest --csv sensor_readings.csv
```

### Validate Database Contents

Runs post-ingestion checks (total rows, per-container counts, UTC timestamp bounds, NULL counts, duplicate key checks, and numeric ranges):

```powershell
.\.venv\Scripts\python.exe -m data_engineering.atmosync.validate
```

### Run Tests

```powershell
.\.venv\Scripts\python.exe -m pytest -v data_engineering/tests
```

## Phase 2: Apache Kafka (KRaft) Streaming Pipeline

Architecture: `Python Sensor Producer → Apache Kafka (KRaft) → Python Consumer → PostgreSQL`

1. Start Apache Kafka `3.9.0` (KRaft mode; leaves the existing `atmosync-postgres` container and `atmosync_pgdata` volume untouched):

   ```powershell
   docker compose --env-file .env -f data_engineering/docker-compose.yml up -d --wait
   ```

2. Create the Kafka topics (`sensor.readings` with 5 partitions, `sensor.readings.dlq` with 1 partition):

   ```powershell
   .\.venv\Scripts\python.exe -m data_engineering.atmosync.kafka_topics
   ```

3. Run the Kafka consumer (reads from `sensor.readings`, routes invalid payloads to `sensor.readings.dlq`, persists valid records idempotently into PostgreSQL, and commits offsets only after DB transaction success):

   ```powershell
   .\.venv\Scripts\python.exe -m data_engineering.atmosync.consumer
   ```

4. In a separate terminal, run the Kafka producer (replay `sensor_readings.csv` safely without creating DB duplicates, or stream live readings):

   ```powershell
   .\.venv\Scripts\python.exe -m data_engineering.atmosync.producer --mode csv --csv sensor_readings.csv
   # Or stream live synthetic batches:
   .\.venv\Scripts\python.exe -m data_engineering.atmosync.producer --mode live --ticks 3 --interval 1.0
   ```

## Phase 3: dbt Core Transformations (`staging` → `intermediate` → `marts`)

Lineage: `public.sensor_readings` (preserved read-only) + `reference` mock seeds → `staging` (views) → `intermediate` (views) → `marts` (tables + materialized view) → Apache Superset.

### 1. Isolated dbt Virtual Environment (`.venv-dbt`)

Keep `.venv` dedicated to ingestion/Kafka/analytics/alerts and install dbt Core into `.venv-dbt`:

```powershell
py -3.12 -m venv .venv-dbt
.\.venv-dbt\Scripts\python.exe -m pip install -r requirements-dbt.txt
```

### 2. Safe `.env` Loading & `profiles.yml`

`dbt_transformations/profiles.yml` uses `env_var()` (`PGHOST`, `PGPORT`, `PGUSER`, `PGPASSWORD`, `PGDATABASE`) with no hardcoded credentials. Because dbt Core does not automatically read `.env`, use the wrapper script `dbt_transformations/run_dbt.py` (which loads `.env` into the child process environment without printing secrets):

```powershell
.\.venv-dbt\Scripts\python.exe dbt_transformations\run_dbt.py debug
.\.venv-dbt\Scripts\python.exe dbt_transformations\run_dbt.py seed
.\.venv-dbt\Scripts\python.exe dbt_transformations\run_dbt.py run
.\.venv-dbt\Scripts\python.exe dbt_transformations\run_dbt.py test
```

### 3. Models & Statistical Logic

- `staging.stg_sensor_readings` (view): standardized 1:1 view over `public.sensor_readings` with UTC date/hour buckets and split `origin_city` / `destination_city`.
- `intermediate.int_container_telemetry_enriched` (view): per-container sequence numbers, 1-hour deltas (`temp_delta_1h`, `humidity_delta_1h`, `vibration_delta_1h`), and trailing 6-reading moving averages (assuming hourly cadence).
- `intermediate.int_container_baseline_drift` (view): compares readings against each container's initial baseline window (default first `12` readings via `baseline_window_readings`). Uses `NULLIF(stddev, 0)` to guard against zero-variance division and flags `|z-score| >= 2.0` (`drift_zscore_cutoff`) as **`is_statistical_drift_anomaly`** — explicitly a **statistical anomaly heuristic, NOT confirmed spoilage**.
- `intermediate.int_container_spoilage_risk` (view): joins mock commodity thermal thresholds, calculates trailing 12-reading PostgreSQL `REGR_SLOPE` (`temp_slope_c_per_hr`), heuristic `estimated_hours_to_critical_temp`, composite `spoilage_risk_score` (`0–100`), and `risk_status` (`NORMAL`, `WATCH`, `HIGH_RISK`).
- `marts.dim_containers` (table): one row per container (`C001`–`C005`).
- `marts.fct_sensor_readings` (table): fact table at grain `(container_id, timestamp_utc)` with native B-tree index and partial anomaly index.
- `marts.mart_container_health_summary` (table): per-container KPIs, latest values, baseline drift, peak `|z-score|`, and anomaly counts.
- `marts.mart_at_risk_containers` (table): Superset-ready spoilage-risk scorecard combining `int_container_spoilage_risk` and `mart_container_health_summary`.
- `marts.mart_market_arbitrage` (table): transparent **MOCK DATA** alternative-market revenue vs. rerouting cost comparison and `rerouting_feasibility` (`RECOMMENDED`, `MONITOR`, `NOT_NEEDED`).

Override defaults via dbt `--vars`, for example:

```powershell
.\.venv-dbt\Scripts\python.exe dbt_transformations\run_dbt.py run --vars '{"baseline_window_readings": 12, "drift_zscore_cutoff": 2.0}'
```

### 4. Data Quality & Monitoring Tests

- Schema tests: `unique`, `not_null`, composite `unique_combination` on `(container_id, timestamp_utc)`, `accepted_values` on `product` / `risk_status` / `rerouting_feasibility`, and `relationships` across `dim_containers`, `mock_commodity_market_profiles`, `mock_rerouting_corridors`, and `mart_at_risk_containers`.
- Singular tests: `assert_no_future_timestamps`, `assert_spoilage_risk_invariants`, `assert_arbitrage_net_benefit_formula`, `assert_arbitrage_feasibility_and_mock_labels` (all error-severity), and `assert_hourly_reading_continuity_per_container` (`severity: warn` monitoring check).

### 5. Apache Superset Connection

Connect Apache Superset to PostgreSQL using:
- **SQLAlchemy URI host/port:** `127.0.0.1:5432` (or `host.docker.internal:5432` if Superset runs inside Docker)
- **Database:** `atmosync_db`
- **Target Schema:** `marts` (`dim_containers`, `fct_sensor_readings`, `mart_container_health_summary`, `mart_at_risk_containers`, `mart_market_arbitrage`)

## Phase 4: Apache Superset Dashboard Platform

Single-container Apache Superset `4.1.1` deployment (1 Gunicorn worker, 4 threads, `1280m` memory limit, no Celery/Redis), bound strictly to `127.0.0.1:8088` with persistent metadata stored in named volume `atmosync_superset_home`.

1. Ensure `.env` contains `SUPERSET_SECRET_KEY`, `SUPERSET_ADMIN_USERNAME`, `SUPERSET_ADMIN_FIRSTNAME`, `SUPERSET_ADMIN_LASTNAME`, `SUPERSET_ADMIN_EMAIL`, and `SUPERSET_ADMIN_PASSWORD` (plus optional `SUPERSET_ANALYST_*` and `SUPERSET_VIEWER_*` accounts; see [.env.example](.env.example) and never commit `.env`).

2. Build and start Superset independently of Kafka and PostgreSQL:

   ```powershell
   docker compose --env-file .env -f dashboard_visualization/docker-compose.superset.yml up -d --build --wait
   ```

3. Initialize metadata, create the admin user, verify `/health`, test PostgreSQL connectivity via `host.docker.internal:5432`, register all `5` `marts` datasets, and configure `AtmoSync Viewer` and `AtmoSync Analyst` roles:

   ```powershell
   .\.venv\Scripts\python.exe dashboard_visualization\setup_superset.py --pg-host host.docker.internal
   ```

4. Access Superset locally at `http://127.0.0.1:8088` using the configured credentials in `.env`. To verify metadata persistence and strict RBAC invariants after a restart:

   ```powershell
   docker compose --env-file .env -f dashboard_visualization/docker-compose.superset.yml restart
   .\.venv\Scripts\python.exe dashboard_visualization\setup_superset.py --pg-host host.docker.internal --verify-only
   ```

## Phase 5: Extended Superset Dashboard & RBAC (`17` Charts, `6` Filters)

Provision or update **AtmoSync – Smart Container Monitoring Dashboard** via the Superset REST API (`dashboard_visualization/create_dashboard.py`, idempotent):

```powershell
.\.venv\Scripts\python.exe dashboard_visualization\create_dashboard.py
```

- **KPI Cards (`7`):** `Total Sensor Readings` (`245`), `Active Containers` (`5`), `Average Temperature (°C)` (`5.61`), `Average Humidity (%)` (`69.02`), `Containers with Statistical Anomalies` (`3`), `At-Risk Containers` (`2` in `WATCH` after latest Dec 8 Kafka ticks), and `Total Arbitrage Opportunity (Mock INR)` (`283,010.00`).
- **Trend & Comparison Charts (`6`):** `Temperature Trend (°C)` and `Humidity Trend (%)` (both scoped via `HISTORICAL_TREND_WINDOW` = `2026-11-23T00:00:00 : 2026-11-26T00:00:00` so the 5 Dec 8 Kafka ticks do not compress the 48-hour historical axis), `Container-wise Temperature Comparison`, `Vibration Analysis by Container`, `Container-wise Spoilage Risk Score`, and `Statistical Anomaly Comparison`.
- **Arbitrage & Operational Tables (`4`):** `Market Revenue vs. Rerouting Cost (Mock INR)` bar chart, `Container Health Summary` table, `At-Risk Containers & Spoilage Indicators` table, and `Market Arbitrage & Rerouting Opportunities (Mock Data)` table.
- **Native Filters (`6`):** `Container ID` (all `17` charts), `Commodity (Product)` (`9` health/risk/arbitrage charts), `Destination` & `Route` (`6` health & risk charts), `Risk Status` (`6` risk & arbitrage charts), and `Time Range` (`8` `fct_sensor_readings` charts).
- **Access Roles (`setup_superset.py`):**
  - `Admin`: Full Superset administrative access.
  - `AtmoSync Analyst`: `68` scoped permissions (`30` base read-only permissions + `32` `ANALYST_EXTRA_PERMISSIONS` covering `Charts`/`Datasets` menus, `can_write`/`can_export` on `Dashboard` & `Chart`, `can_csv`/`can_explore` on `Superset`, `Explore` & `Datasource` metadata/samples, `can_read` on `Database`, and SQL Lab `SQLLab`/`SavedQuery` access + `1` `schema_access` on `[AtmoSync PostgreSQL].[marts]` + `5` explicit `marts` `datasource_access` permissions), verified free of Database/User/Security administration permissions.
  - `AtmoSync Viewer`: `35` scoped permissions (`30` `VIEWER_READ_ONLY_PERMISSIONS` + `5` explicit `marts` `datasource_access` permissions). Includes `can_write` on `DashboardFilterStateRestApi` solely for interactive dashboard filter state while explicitly excluding all Dashboard/Chart/Dataset/Database/SavedQuery write/edit/delete permissions, SQL Lab access, User/Role management, and unrestricted `all_datasource_access`/`all_database_access` permissions.

## Week 3 & Week 4: Risk Analytics, Arbitrage, Automation & Optimization

1. **Python Spoilage-Risk & Mock Arbitrage Engine (`data_engineering/atmosync/analytics.py`):**
   - Computes container baseline deviations (`12`-reading initial baseline), trailing `12`-reading ordinary-least-squares slope (`compute_linear_slope`), heuristic `estimated_hours_to_critical_temp` (linear projection capped at `168.0h` only when upward slope `>= 0.02 °C/hr`; **NOT** a biologically validated shelf-life model), composite `spoilage_risk_score` (`0–100`), and `risk_status` (`NORMAL`, `WATCH`, `HIGH_RISK`).
   - Evaluates alternative-market rerouting using `dbt_transformations/seeds/mock_commodity_market_profiles.csv` and `mock_rerouting_corridors.csv`:
     `Net Potential Benefit = Alternative Market Revenue − Original Market Revenue − Additional Rerouting Cost`.
     Preservation factors use `salvage_value_ratio_if_at_risk` for `HIGH_RISK`, `0.85` for `WATCH`, and `1.00` for `NORMAL`; all revenue, distance, cost, and net benefit values are labelled **`MOCK DATA`**.
   - Maintains 100% numeric and classification parity with dbt PostgreSQL models (`test_python_and_postgresql_marts_exact_parity`).
   - Run locally: `.\.venv\Scripts\python.exe -m data_engineering.atmosync.analytics --source db`

2. **dbt Seeds & Advanced Risk/Arbitrage Marts (`dbt_transformations/`):**
   - `intermediate.int_container_spoilage_risk` (view using PostgreSQL `REGR_SLOPE`), `marts.mart_at_risk_containers` (table), and `marts.mart_market_arbitrage` (table), validated by `104` dbt data tests.

3. **Automated dbt Execution & Windows Task Scheduler (`dbt_transformations/automate_dbt.py`):**
   - Executes `dbt seed` → `dbt run` → `dbt test` sequentially via `run_dbt.py` (which loads `.env` without exposing secrets), stops on the first non-zero exit, and records structured output to `dbt_transformations/logs/automation.log` and `last_automation_run.json`.
   - `dbt_project.yml` configures `on-run-end: "{{ refresh_optimization_matview() }}"` so `marts.mv_container_risk_overview` is preserved and concurrently refreshed whenever dbt rebuilds `marts`.
   - **Registered Windows Task Scheduler Job:** `\AtmoSync_dbt_Automation` is registered in Windows Task Scheduler under least-privileged `LogonType: Interactive`, `RunLevel: Limited` (`UserId: sania`):
     - **Schedule:** Daily at `09:00:00` local time (`India Standard Time`, UTC+05:30).
     - **Command:** `C:\Users\sania\Documents\Atmosync-un\.venv-dbt\Scripts\python.exe C:\Users\sania\Documents\Atmosync-un\dbt_transformations\automate_dbt.py`
     - **Working Directory (`Start In`):** `C:\Users\sania\Documents\Atmosync-un`
     - **Runtime Requirements:** Docker Desktop / PostgreSQL (`atmosync-postgres` on `127.0.0.1:5432`) must already be running and Windows must be powered on with user `sania` signed in (`StartWhenAvailable` runs missed jobs at next interactive logon).
     ```powershell
     .\.venv-dbt\Scripts\python.exe dbt_transformations\automate_dbt.py
     schtasks /Run /TN AtmoSync_dbt_Automation
     schtasks /Query /TN AtmoSync_dbt_Automation /FO LIST /V
     ```

4. **PostgreSQL Optimization Instead of Snowflake Clustering (`data_engineering/sql/002_optimize_indexes_and_matviews.sql`, `optimize_db.py`):**
   - Implements PostgreSQL 16 optimization equivalents in place of Snowflake clustering keys and Snowflake materialized views:
     - Covering index `idx_sensor_readings_ts_container_cover` (`INCLUDE (temperature_c, humidity_pct, vibration_g)`) and expression index `idx_sensor_readings_product_lower_ts` on `public.sensor_readings`.
     - Persistent native dbt `indexes=` B-tree configurations on `fct_sensor_readings`, `mart_at_risk_containers`, and `mart_market_arbitrage`, plus partial anomaly index `idx_fct_sensor_anomaly_true` (`WHERE is_statistical_drift_anomaly IS TRUE`) via `post_hook`.
     - `MATERIALIZED VIEW marts.mv_container_risk_overview` with unique index `ux_mv_container_risk_container_id`, kept synchronized via `REFRESH MATERIALIZED VIEW CONCURRENTLY` inside `macros/refresh_optimization_matview.sql`.
     ```powershell
     .\.venv\Scripts\python.exe -m data_engineering.atmosync.optimize_db --apply --benchmark
     ```

5. **Risk & Arbitrage Alerting with Deduplication (`data_engineering/atmosync/alerts.py`):**
   - Evaluates **both** container risk thresholds (`ALERT_ENABLE_RISK`, `ALERT_MIN_RISK_SCORE`, `ALERT_MIN_ABS_ZSCORE`, `ALERT_MAX_HOURS_TO_CRITICAL`, `ALERT_ALLOW_WATCH`) and **MOCK DATA** arbitrage opportunities (`ALERT_ENABLE_ARBITRAGE`, `ALERT_MIN_ARBITRAGE_BENEFIT_INR` default `25000.0`, `ALERT_ELIGIBLE_FEASIBILITIES` default `RECOMMENDED,MONITOR`), ignoring zero/negative benefits, missing destinations, non-finite financials, and ineligible feasibility statuses.
   - Deduplicates risk (`state[container_id] = "{cid}|{risk_status}|{ts}"`) and arbitrage (`state["arbitrage:{cid}"] = "ARBITRAGE|{cid}|{orig}->{alt}|{feasibility}|{net:.2f}"`) **independently** in `data_engineering/logs/alert_state.json`, reporting separate `Risk alerts suppressed` and `Arbitrage alerts suppressed` counts alongside `suppressed_duplicates`.
   - `_load_state()` safely handles missing, empty, invalid JSON, and non-dictionary JSON files without altering or deleting malformed state files; `--dry-run` skips JSONL writes, state updates, external dispatch, and blocks `--reset-state` from deleting `alert_state.json`.
   - Slack Webhook (`dispatch_slack_alert`) and SMTP email (`dispatch_email_alert`) dispatchers are implemented and unit-tested with mocks; **live external Slack/Email delivery has not been verified** because external credentials are not configured in `.env`.
     ```powershell
     # Safe dry run against live PostgreSQL or CSV (does not modify logs/state or send external alerts):
     .\.venv\Scripts\python.exe -m data_engineering.atmosync.alerts --source db --dry-run
     .\.venv\Scripts\python.exe -m data_engineering.atmosync.alerts --source csv --csv sensor_readings.csv --dry-run
     ```

## Limitations and Synthetic Data Disclaimer

- **Synthetic Dataset & Live Simulation:** `sensor_readings.csv` contains `240` simulated hourly readings (`C001`–`C005`, `48` each) generated by `generate_data.py`; Kafka live simulation added `5` validated readings (`245` rows currently in PostgreSQL).
- **No Physical Hardware:** No physical IoT sensors or live transport hardware are connected to this pipeline.
- **Statistical Anomaly Detection Is Not Confirmed Spoilage:** Anomaly detection (`|z-score| >= 2.0` vs. initial 12 readings), `spoilage_risk_score`, and linear `estimated_hours_to_critical_temp` are software heuristics and do **not** represent biologically validated food spoilage or shelf-life predictions.
- **Mock Arbitrage Assumptions:** Commodity prices, payload weights, salvage ratios, corridor distances, speeds, and diversion fees in `dbt_transformations/seeds/` are clearly marked **sample/mock figures (`is_mock_data = true`)**, not live commercial quotes.
- **Unverified Live External Alerting:** Slack webhook and SMTP email dispatchers are implemented and tested via mocks, but **live external delivery is unverified** because external webhook/SMTP credentials are not configured in `.env`.
- **Windows Task Scheduler Local Dependency:** `\AtmoSync_dbt_Automation` depends on the local Windows environment being powered on with user `sania` signed in (`LogonType: Interactive`) and `atmosync-postgres` already running (`127.0.0.1:5432`).
- **Dashboard Filter Scope & Local Superset Footprint:** Due to normalized star-schema relationships (`marts.fct_sensor_readings` avoids duplicating `product`/`route`/`risk_status`), `Container ID` filters all `17` charts while `Commodity`, `Destination`, `Route`, `Risk Status`, and `Time Range` scope their respective datasets; Superset runs as a single Gunicorn worker backed by local SQLite metadata (`atmosync_superset_home`).

## Verified Status & Test Results

- **PostgreSQL & CSV Dataset:** `240` baseline rows in `sensor_readings.csv`; **`245` validated rows** in PostgreSQL `public.sensor_readings` (`49` per container, zero NULLs, zero duplicates).
- **Python Test Suite (`.\.venv\Scripts\python.exe -m pytest -v`):** **`35` passed in `6.84s`** (`0` failed, `0` skipped — covering ingestion, Kafka KRaft + DLQ integration, spoilage risk, mock arbitrage, Python/PostgreSQL parity, risk + arbitrage alerts, dry-run/reset safety, state hardening, automation log isolation, optimization SQL, and Superset dashboard/RBAC checks).
- **dbt Core (`automate_dbt.py` via Windows Task Scheduler):** `2/2` seeds, **`9/9` models** (`245` fact rows), and **`104` dbt data tests** (`104 PASS, 1 WARN, 0 ERROR` summary with `on-run-end` hook; specifically `103` passing data tests + `1` passing hook + `1` expected `WARN 5` in `assert_hourly_reading_continuity_per_container` caused by the multi-day timestamp gap between the November 23–25 CSV baseline window and the December 8 live Kafka batch).
- **Windows Task Scheduler (`AtmoSync_dbt_Automation`):** Registered daily at `09:00` IST (`RunLevel: Limited`) and manually executed via `schtasks /Run` -> **`LastTaskResult: 0`**, `overall_status: "SUCCESS"` in `dbt_transformations/logs/last_automation_run.json`.
- **PostgreSQL `EXPLAIN ANALYZE` (`optimize_db.py --benchmark`):** `0.122 ms` (`Index Only Scan`) vs. `0.304 ms` (`Seq Scan` forced) on `public.sensor_readings`; `0.016 ms` on `marts.mv_container_risk_overview`.
- **Superset RBAC & Dashboard (`setup_superset.py --verify-only` & `create_dashboard.py`):** All `5` `marts` datasets, **`17` live charts**, **`6` native filters**, `AtmoSync Viewer` (`35` read-only permissions), and `AtmoSync Analyst` (`68` scoped permissions) verified against running Superset.

## Contributions & Credits

### Sania Maheen – Data Engineering, Streaming, dbt, Analytics, Optimization & Week 4 Integration

- **Weeks 1–2 Data Engineering & Streaming:** Python ingestion and Pydantic validation (`ingest.py`, `validate.py`, `config.py`, `db.py`), PostgreSQL 16 constraints and indexing (`001_add_constraints_and_indexes.sql`), Apache Kafka 3.9.0 KRaft setup and topics (`docker-compose.yml`, `kafka_config.py`, `kafka_topics.py`), idempotent producer and DLQ-enabled manual-commit consumer (`producer.py`, `consumer.py`), and `staging` → `intermediate` → `marts` dbt Core pipeline (`stg_sensor_readings`, `int_container_telemetry_enriched`, `int_container_baseline_drift`, `dim_containers`, `fct_sensor_readings`, `mart_container_health_summary`).
- **Week 3 Kafka Reliability, Spoilage-Risk Analytics & Arbitrage Marts:** Isolated Kafka integration tests, Python spoilage-risk & mock arbitrage engine (`analytics.py`), mock seed tables (`mock_commodity_market_profiles.csv`, `mock_rerouting_corridors.csv`), `int_container_spoilage_risk`, `mart_at_risk_containers`, `mart_market_arbitrage`, Python/SQL parity verification, and singular/schema dbt invariant tests.
- **Week 4 Automation, PostgreSQL Optimization, Alerting, RBAC & Dashboard Enhancements:** Scheduled dbt runner (`automate_dbt.py`, Windows Task Scheduler `AtmoSync_dbt_Automation`), PostgreSQL covering/expression/partial indexes and concurrently refreshed materialized view (`optimize_db.py`, `002_optimize_indexes_and_matviews.sql`, `refresh_optimization_matview.sql`), risk + mock arbitrage deduplicated alerting with hardened state/dry-run safety (`alerts.py`), Superset RBAC (`AtmoSync Viewer` & `AtmoSync Analyst` in `setup_superset.py`), Week 4 Superset dashboard extensions (`17` charts, `6` filters, historical trend window scoping in `create_dashboard.py`), regression tests (`test_alerts_and_automation.py`, `test_superset_scripts.py`), and documentation (`README.md`, `docs/PROJECT_GUIDE.md`).

---

### Vigneshwar – Weeks 1–2 Synthetic Dataset & Initial Superset Dashboard

- Original synthetic cold-chain dataset and generator script (`sensor_readings.csv` and `generate_data.py`) simulating `C001`–`C005` with gradual cooling drift on `C002`.
- Initial Weeks 1–2 Apache Superset dashboard visualization (`AtmoSync – Smart Container Monitoring Dashboard` baseline layout, 10 initial telemetry/health charts, 4 initial native filters, and methodology disclaimer).

*(Note: Week 3 dashboard ownership remains unassigned unless independent commit or repository evidence establishes attribution.)*
