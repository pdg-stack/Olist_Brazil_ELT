# Architecture and system design

**Audience:** a data engineer who is new to this repository and wants to understand how every piece fits and why it was built that way.

**Related documents:** [README](../README.md) (quick start) · [code-tree.md](code-tree.md) (what each file is) · [aws_s3_setup.md](aws_s3_setup.md) (S3 and IAM setup) · [bronze_ingestion.md](bronze_ingestion.md) (how data is loaded into bronze) · [superset_dashboard.md](superset_dashboard.md) (importing the dashboard) · [adr/](adr/) (one decision record per major technology choice) · [prd/](prd/) (the original requirements and build steps).

## Contents

1. [Purpose and scope](#1-purpose-and-scope)
2. [System overview](#2-system-overview)
3. [End-to-end data flow](#3-end-to-end-data-flow)
4. [Source data and staging](#4-source-data-and-staging)
5. [Scripts](#5-scripts)
6. [Warehouse and environments](#6-warehouse-and-environments)
7. [Orchestration (Airflow)](#7-orchestration-airflow)
8. [Ingestion (bronze)](#8-ingestion-bronze)
9. [Transformation (dbt)](#9-transformation-dbt)
10. [Data quality and testing](#10-data-quality-and-testing)
11. [Serving (Superset)](#11-serving-superset)
12. [Security](#12-security)
13. [Failure handling and observability](#13-failure-handling-and-observability)
14. [Delivery: Git, CI and promotion](#14-delivery-git-ci-and-promotion)
15. [Decisions, trade-offs and known limitations](#15-decisions-trade-offs-and-known-limitations)

## 1. Purpose and scope

This is a hands-on ELT project built on the public **Olist Brazilian e-commerce dataset** (about 100,000 orders from 2016 to 2018). It extracts the data from files in S3, loads it unchanged into a warehouse, and transforms it with dbt into tables ready for analysis and a dashboard. It answers business questions such as: how much revenue per state and month, how often are deliveries late, does heavy rain on the way delay orders, how do customer review scores look, and how many customers come back.

**In scope:** staging the dataset in S3; loading it into Postgres; weather enrichment; a layered dbt project with tests and history tracking; a daily Airflow pipeline across three environments (dev, staging, prod); a Superset dashboard; summary email; CI; documentation.

**Out of scope:** real-time or streaming data, cloud-hosted infrastructure for the warehouse and Airflow (everything runs in Docker on one laptop), and automatic deployment.

**The simulated clock.** The dataset is history, but the pipeline is built to behave like a daily feed. The pipeline's "today" is the real run date minus **3,290 days** (470 whole weeks, so weekdays line up). A run on 2026-12-11 therefore loads everything dated up to 2017-12-07. Each real day, one more simulated day of files becomes available. Delivery dates in the source can lie after the simulated "today"; gold marks those deliveries as *not yet observed* instead of treating them as late or on time.

## 2. System overview

![Architecture diagram](diagrams/architecture.png)

*Source of the diagram: [diagrams/architecture.json](diagrams/architecture.json). Regenerate it with the `/archify` skill and `scripts/capture_screenshots.py`.*

Everything except S3, GitHub and the two external data APIs runs in Docker on one machine, as two separate projects:

| Component | What it is | Where / port |
|---|---|---|
| **Warehouse** | Postgres 16.16, one server, three analytics databases | container `warehouse_db`, host port 5433 |
| **Superset** | Superset 6.1.0 (custom image with the Postgres driver) | container `superset_app`, port 8088 |
| **Superset metadata** | Its own Postgres 16.16 (dashboards, users, saved connections) | container `superset_metadata_db`, port 5435 |
| **Airflow** | Astro Runtime 3.4 (Airflow 3.4.0): api-server, scheduler, dag-processor, triggerer | port 8080 |
| **Airflow metadata** | The Postgres that Astro starts for Airflow | port 5434 |
| **dbt** | dbt-core 1.12.7 with dbt-postgres 1.11.0, in a separate virtual environment inside the Airflow image | runs inside Airflow tasks |
| **S3** | One private bucket (prefix `daily_uploads`) | AWS, region ap-south-1 |
| **Gmail SMTP** | Sends the summary email | smtp.gmail.com:587 |
| **GitHub** | Repository, pull requests, Actions CI | `pdg-stack/Olist_Brazil_ELT` |

The root `docker-compose.yml` runs the warehouse, Superset and its metadata database. The Astro project in `airflow/` runs Airflow. The two projects are separate, so Airflow reaches the warehouse and Superset through the host (`host.docker.internal`). `scripts/stack.ps1` starts and stops both in the right order.

## 3. End-to-end data flow

```text
Kaggle ──download──> data/raw ──split into daily files──> data/processed ──upload──> S3
                                                                                       │
Open-Meteo API ──hourly weather──┐                                                     │
Municipalities CSV ──capitals────┤                                                     ▼
                                 └──────────────> ingest_olist_bronze ──> bronze (raw text, insert-only)
                                                                                       │
                       seeds (6 lookup tables) ─────────────────────────────┐          ▼
                                                                            └──> silver (typed, synced in place)
                                                                                       │
                                                                          snapshots <──┤  (SCD type 2 history)
                                                                                       ▼
                                                                                 gold (star schema + KPIs)
                                                                                       │
                                                                                       ▼
                                                                          Superset dashboard (15 charts)
```

Every table written by ingestion or by dbt also leaves one row in `audit.job_runs`.

**What one daily run does.** The parent DAG `daily_pipeline` (schedule `@daily`, which runs the `prod` environment by default; or a manual trigger with an `environment` and an optional `run_date`) does this, in order:

1. `check_env_branch`: the checked-out git branch must match the environment (dev → `dev`, staging → `staging`, prod → `main`), or the run stops.
2. `extract` triggers **`ingest_olist_bronze`**: appends new S3 files to bronze, creates the capitals table once, and loads missing hourly weather.
3. `transform` triggers **`transform_olist`**: dbt seeds, tests, source freshness, silver, silver snapshots, gold and gold snapshots, each as its own task.
4. `refresh_superset` triggers **`refresh_superset`**: re-syncs the dashboard's datasets and runs every chart's query.
5. `build_summary` and `send_summary` build and send one email about the whole run (success or failure).

**Where each kind of data lives** (in each of the three analytics databases):

| Schema | Content | Written by |
|---|---|---|
| `bronze` | Source data exactly as received (all columns text) plus load metadata; 8 Olist tables, `weather_observations`, `state_capitals` | Airflow ingestion tasks |
| `seeds` | Six small lookup tables from CSV files in the dbt project | `dbt seed` |
| `silver` | Cleaned, typed, de-duplicated tables, one row per business key, with `_created_at` / `_updated_at` | dbt |
| `gold` | Dimensions, facts and KPI tables | dbt |
| `snapshots` | History of changing rows (SCD type 2) | dbt snapshots |
| `audit` | `job_runs`: one row per table touched per task try | ingestion and dbt |

## 4. Source data and staging

**The Olist dataset** ([Kaggle: olistbr/brazilian-ecommerce](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce)) has nine CSV files: orders, items, payments, reviews, customers, sellers, products, geolocation and a category translation table. `customer_id` is created per order; the real person is `customer_unique_id`.

**Partitioning into daily files.** `scripts/stage_data_s3.py` splits the transactional tables by day so a daily pipeline can load "one more day" at a time:

| Table | File location in S3 | Split by |
|---|---|---|
| `orders`, `order_items`, `order_payments` | `daily_uploads/<table>/date_YYYY-MM-DD/<table>.csv` | Order purchase date (items and payments borrow it from their order) |
| `order_reviews` | `daily_uploads/order_reviews/date_YYYY-MM-DD/order_reviews.csv` | Review creation date |
| `customers`, `geolocation`, `products`, `sellers` | `daily_uploads/<table>/<table>.csv` | Not split (loaded once) |

`product_category_name_translation.csv` is deliberately **not** in S3: it is a dbt seed, kept in version control and loaded by dbt alone.

**Known quirks of the data** (handled, and covered by tests marked `warn`):
- 64 of 99,224 reviews are dated *before* their order was purchased, so on an early simulated date a review can exist without its order. The relationship test from reviews to orders is a warning.
- Some orders have a carrier pickup date before the purchase date; some payments do not add up to items plus freight; a few geolocation zip codes have coordinates outside Brazil; 13 products have no translated category.
- Source column names contain a typo (`product_name_lenght`); silver renames them.

**Weather.** [Open-Meteo](https://open-meteo.com/) provides free hourly history. The project loads 14 hourly variables (temperature, apparent temperature, humidity, dew point, precipitation, rain, snowfall, snow depth, weather code, cloud cover, low cloud cover, wind speed, wind gusts, soil moisture) for the **27 state capitals only**, each standing in for every city of its state. Times are stored in UTC; gold converts them to each capital's local calendar day.

**State capitals** come from a public Brazilian municipalities dataset on GitHub (pinned to one commit), filtered to the 27 capitals, with coordinates and IANA time zone.

## 5. Scripts

All scripts are in `scripts/`. They run on the laptop (not in Airflow) and read their settings from the root `.env`.

| Script | Purpose | Run |
|---|---|---|
| `stage_data_s3.py` | Three stages. `download`: fetch the dataset from Kaggle into `data/raw`. `process`: split the transactional tables into daily files under `data/processed` (and copy the static ones). `upload`: send every file to S3 under `S3_PREFIX`, keeping the folder layout. Uses the uploader IAM keys. Safe to re-run: uploads overwrite the same keys. | `uv run python scripts/stage_data_s3.py download process upload` |
| `change_seller_in_s3.py` | Optional. Uploads one extra file (`sellers_change_<timestamp>.csv`) with a single seller moved to another city, so the next ingestion creates a second version of that seller and the SCD type 2 snapshot has something to capture. It must be a new file because the loader skips files it has already loaded. Use `--dry-run` to preview. | `uv run python scripts/change_seller_in_s3.py [--seller-id ID] [--new-city NAME] [--dry-run]` |
| `stack.ps1` | Starts, stops or shows the status of the whole local stack (compose first, then Astro, with fixed ports). Never deletes volumes and never runs `astro dev kill`. | `.\scripts\stack.ps1 start` (or `stop`, `restart`, `status`) |
| `capture_screenshots.py` | Captures the diagram PNG and the dashboard screenshots with Playwright and the installed Chrome. Playwright is fetched for that run only. | `uv run --with playwright python scripts/capture_screenshots.py all` |
| `notebooks/01_eda_olist.ipynb` | The exploratory analysis that informed the daily partitioning rules and the choice of weather locations. | Open in Jupyter |

## 6. Warehouse and environments

One Postgres server holds **three analytics databases**, one per environment: `analytics_dev`, `analytics_staging` and `analytics_prod`. All three get the same schemas and the same tables; only the data and the simulated date differ. The startup scripts in `warehouse/init/` create the databases, roles and schemas on the first start (`01_databases.sql`, `02_roles.sh`, `include/schemas.sql`).

**Roles (least privilege).** Passwords come from environment variables; nothing is hard-coded.

| Role | Can do |
|---|---|
| `extractor_user` (Airflow ingestion) | Owns and writes `bronze`; reads `seeds`; adds and closes rows in `audit.job_runs` |
| `dbt_user` (dbt) | Reads `bronze`; owns `seeds`, `silver`, `gold` and `snapshots`; adds and closes rows in `audit.job_runs`; also used for the read-only summary queries |
| `superset_user` (Superset) | Reads `gold` only |
| admin (`POSTGRES_USER`) | Owns `audit`; used for setup and as a SQL client login |

**Environment to database to branch.** The `environment` parameter (`dev`, `staging`, `prod`) is the single switch:

| Environment | Database | Required git branch | dbt target |
|---|---|---|---|
| dev | `analytics_dev` | `dev` | `dev` |
| staging | `analytics_staging` | `staging` | `staging` |
| prod | `analytics_prod` | `main` | `prod` |

`include/helper.py` holds the mappings. Airflow tasks open the matching database through `PostgresHook(..., database=...)`; dbt picks it with `--target`.

## 7. Orchestration (Airflow)

**Setup.** Airflow runs from the Astro project in `airflow/` on the Astro Runtime 3.4 image. The `Dockerfile` adds a separate virtual environment (`dbt_venv`) with pinned dbt, so dbt's dependencies never clash with Airflow's. Connections are environment variables in `airflow/.env`.

**DAGs.** One parent and three children, each started with `TriggerDagRunOperator`:

| DAG | Role | Tasks |
|---|---|---|
| `daily_pipeline` | Parent, scheduled `@daily` | `check_env_branch` → `extract` → `transform` → `refresh_superset` → `build_summary` → `send_summary` |
| `ingest_olist_bronze` | Load bronze | `load_s3_table` (one mapped task per table, in parallel) → `generate_state_capitals` → `load_hourly_weather` |
| `transform_olist` | Run dbt | `seed`, `test_seeds`, `source_freshness`, `test_bronze`, `run_silver`, `test_silver`, `snapshot_silver`, `run_gold`, `test_gold`, `snapshot_gold` |
| `refresh_superset` | Dashboard upkeep | `check_env_db` → `refresh_datasets` → `check_dashboard_charts` |

**Passing the environment down.** The parent has two parameters, `environment` and `run_date`. It passes them to every child through `conf`, written as templates (`"{{ params.environment }}"`). Each child declares the same parameters; when a run starts, values in `conf` replace the child's defaults key by key, so a child works the same whether the parent or a person triggered it. Each child run gets a fixed id (`<parent run id>__extract`, `__transform`, `__refresh_superset`), which lets the summary email find them afterwards.

**Rules that apply to every DAG.** `max_active_runs=1` (dbt writes to shared folders); default `retries=2` with a 5-minute delay; the trigger tasks use `retries=0` and `wait_for_completion=True`, so a failed child fails the parent; test tasks use `retries=0` because retrying cannot fix bad data. New DAGs start paused in Airflow and must be switched on once.

**The branch check** reads `.git/HEAD` from a read-only mount of the repository's `.git` folder (`airflow/docker-compose.override.yml`). It needs no `git` program and avoids git's ownership checks. It prevents running prod from the dev code, and the other way round.

**The simulated clock in code.** `include/helper.py::get_cutoff(run_date)` returns the run date (or today in Asia/Kolkata) minus 3,290 days. Ingestion loads files and weather up to that date.

## 8. Ingestion (bronze)

See [bronze_ingestion.md](bronze_ingestion.md) for the full walkthrough. In short:

- **Insert-only.** Bronze rows are never updated or deleted. Every column is text; load metadata is added: `_source_key` (the S3 key or API request), `task_instance_id` and `_created_at`.
- **Re-runs add no duplicates.** The loader remembers which S3 keys it has already loaded (`_source_key`) and skips them; weather continues from the day after the latest stored hour per state.
- **S3 tables** load in parallel (one mapped Airflow task per table). Each file goes through a temporary staging table with `COPY`, then into bronze; one transaction per table.
- **State capitals** are created once (the task is skipped when `bronze.state_capitals` exists), because they never change.
- **Weather** loads missing days for each capital, with a 10-second pause between capitals to stay under the API's rate limit. Requests retry on timeouts, 429 and 5xx answers, and **each capital is committed as soon as it loads**, so a failure keeps the work already done.
- **Audit.** Each ingestion task writes one row per table to `audit.job_runs` (`started`, then `success` or `failed`).

## 9. Transformation (dbt)

The dbt project is in `airflow/include/transformations_dbt/` (inside the Airflow project so the containers see it). Models build into plain `silver` and `gold` schemas in each database (a custom `generate_schema_name` macro). `dbt_utils` is the only package.

**Sources and seeds.** `models/sources/sources.yml` declares the bronze tables with freshness rules (warn after 2 days; one-time tables are exempt). The six seeds are small lookups kept in git: the category translation (from the Olist dataset itself) and five written for this project from public knowledge (`br_holidays`, `order_status`, `payment_type`, `review_score_bucket`, `product_category_group`). Treat those five as assumptions to review. Seed column types are declared in `seeds.yml`.

**Silver (11 models).** One model per source table: real types, fixed column names, one row per business key (`dedup_latest` keeps the latest loaded row), plus `top_order_cities` (cities covering the top 75% of orders). Silver is **updated in place** with a custom incremental strategy called `sync` (`macros/sync_strategy.sql`):

- The model's query returns the full current picture. The strategy then **deletes** rows whose key disappeared, **updates** rows whose values changed and **inserts** new keys, in one statement. Unchanged rows are not touched.
- Every silver table carries `_created_at` (when the key first appeared) and `_updated_at` (when its values last changed), so history is visible and honest.
- Safety: if the query returns no rows at all, nothing is deleted. Full refresh is disabled (`full_refresh: false`) because it would reset every watermark, and a changed column list fails the build (`on_schema_change: fail`) so it has to be handled on purpose.

**Snapshots (SCD type 2).** Four snapshots keep history: `dim_seller` and `dim_product` (gold dimensions, compared by column values), and `orders` and `order_reviews` (silver tables, compared by `_updated_at`). Rows that disappear are closed (`hard_deletes: invalidate`). Snapshot times are real time, not simulated time.

**Gold (16 models).**
- **Dimensions:** `dim_customer`, `dim_seller`, `dim_product`, `dim_date`.
- **Facts:** `fct_orders` (one row per order, with item, payment, review and weather columns), `fct_order_items`, `fct_payments`, `fct_reviews`, `fct_weather_daily` (one row per state and local day, summarising all 14 weather measures).
- **KPI tables:** `kpi_daily_sales`, `kpi_monthly_delivery_by_state`, `kpi_delivery_by_precipitation`, `kpi_seller_scorecard`, `kpi_monthly_customers`, plus `kpi_customer_monthly` and `kpi_cohort_monthly` for retention cohorts.
- It is a **star schema** (a fact constellation: several facts share the dimensions). Dimensions and facts have **enforced contracts**: every column and its type is listed in `schema.yml`, and primary and foreign keys are created in Postgres, so the schema can be drawn as an ERD.
- `fct_orders` joins weather for the customer's state capital on the purchase day and delivery day, and summarises weather across the transit and overdue windows. Only deliveries that already happened on the simulated clock get delay metrics.

**Macros** keep the SQL short and consistent: `cast_nullable`, `dedup_latest`, `br_region`, `local_date_from_utc`, `precip_band`, `watermark_columns`, `sync_strategy` and the audit macros. One generic test (`column_not_before`) and one singular test (payments against order totals) are project-specific.

**Audit logging by dbt.** When dbt runs inside Airflow it writes one `audit.job_runs` row per table it builds (`macros/audit_log.sql`): silver writes exact inserted, updated and deleted counts in the same statement as the data change; an `on-run-end` hook writes the other tables (seeds, gold, snapshots) and every failure with dbt's error message. Outside Airflow (for example a laptop run) nothing is written.

## 10. Data quality and testing

- **155 dbt data tests** across seeds, silver and gold: unique, not null, accepted values, relationships, ranges, date order, and `dbt_utils` checks. Known data quirks are tests with `severity: warn`, so they are reported without stopping the run.
- **Where they run.** `test_seeds`, `test_silver` and `test_gold` are separate tasks after the matching build task; a failing test stops the run at that layer. `source_freshness` runs before silver.
- **Gold contracts** catch a model whose columns drift from `schema.yml`.
- **CI** runs on every pull request to `staging` and `main`: `project-loads` (every DAG imports; `dbt parse` succeeds) and `secret-scan` (gitleaks).
- **Not covered:** there are no unit tests for the Python code and no lint or type checks. Problems that only appear against tables that already exist are caught by running the pipeline on `staging`, which holds the previous version's tables.

## 11. Serving (Superset)

Superset 6.1 reads `gold` through `superset_user`. The **Olist Brazil E-commerce** dashboard has 15 charts on 8 datasets: four headline numbers, monthly revenue, revenue by state, late rate by month and by state, late rate by rain on the delivery day and by heavy-rain days in transit, review scores, new versus returning customers, a cohort retention heatmap, a cohort customer table and the top sellers, with a customer-state filter.

Superset points at **one environment at a time**. Its database connection is switched by hand and named `warehouse_db_<environment>` (for example `warehouse_db_staging`). The `refresh_superset` DAG uses that name to skip itself when a run is for another environment, then re-syncs each dataset's columns and runs every chart's query, failing if any chart errors or returns no rows. Superset has no result cache here, so charts always show live data.

The dashboard is exported to `superset/dashboards/olist_brazil_dashboard.zip` (no passwords inside) and imported by hand on a fresh Superset: see [superset_dashboard.md](superset_dashboard.md). Screenshots are in `docs/screenshots/`.

![Dashboard](screenshots/dashboard_overview.png)

## 12. Security

- **Secrets** live only in git-ignored `.env` files (root and `airflow/`); the committed `.env.example` files list variable names and placeholders. A secret scan runs in CI, and the full git history was scanned before the repository was made public.
- **Database roles** are separate per job and have only the rights they need (section 6); no password is written in code or SQL.
- **AWS.** The bucket is private. Two IAM users each have one policy: `olist_s3_uploader` can write (used by the staging script on the laptop) and `olist_s3_reader` can read (used by Airflow). Root keys are never used. See [aws_s3_setup.md](aws_s3_setup.md).
- **Email.** Gmail sends through an app password stored in `airflow/.env`.
- **Superset** requires `SUPERSET_SECRET_KEY` from the environment (it fails to start without it). Airflow reaches Superset's API with a dedicated user.
- **Network.** The warehouse (5433), Superset (8088) and Superset's metadata database (5435) are published on `127.0.0.1` only, so nothing outside the laptop can reach them; Airflow reaches the warehouse and Superset through the host. The `.git` folder is mounted read-only for the branch check. The warehouse container uses `restart: unless-stopped`, so it stays stopped after `stack.ps1 stop` even when Docker Desktop restarts.
- **GitHub.** The repository is public. Rulesets on `staging` and `main` require pull requests and the two CI checks, and block force-pushes and deletion. Commits use the GitHub noreply address.

## 13. Failure handling and observability

**Where to look.**

| Question | Look at |
|---|---|
| Did the run work, and what changed? | The summary email (one per run) |
| Which tables were touched, how many rows, what failed? | `audit.job_runs` (columns: DAG run id, job name, schema, table, status, rows inserted / updated / deleted, error message) |
| What did a task do? | Its task log in the Airflow UI |
| Why did a dbt step fail? | The task log of that step; failed tables also appear in `audit.job_runs` with dbt's message |
| Is the source data fresh? | `source_freshness` in `transform_olist` |

**The summary email** has three tables: a row per schema (tables, OK, failed, rows added, updated and deleted, total rows, status) read from `audit.job_runs`; a row per DAG (run state, task counts by state, duration) read from Airflow's REST API; and a list of failures. The subject says `SUCCESS` or `FAILED`. The email is sent even when the run failed; the run is then marked failed afterwards.

**Recovering from a failure.** Fix the cause, then in the Airflow UI clear the failed task (with its downstream tasks) in the child run. The run continues from there; ingestion picks up where it stopped, and one weather capital's committed work is kept.

**Known external failure modes.**
- *Open-Meteo timeouts or rate limits*: retried automatically; the run resumes from the first capital still missing.
- *The laptop sleeping during a run* freezes Docker; on waking, Airflow can mark running tasks as lost. Clear and rerun them.
- *The Superset connection pointing at another environment*: `refresh_superset` skips itself with a message.

## 14. Delivery: Git, CI and promotion

**Branches.** `dev` is where work happens; `staging` is the integration branch; `main` is production. Changes move by **pull request** only (`dev` → `staging` → `main`), merged with a merge commit and never squashed; a ruleset blocks direct pushes, force-pushes and deletion on `staging` and `main`.

**CI** (`.github/workflows/ci.yml`) runs on pull requests to `staging` and `main`: `project-loads` and `secret-scan`, both required.

**Promotion.** Merge to `staging`, switch the checkout to `staging`, run `daily_pipeline` with `environment=staging`, then repeat for `main` and `prod`. The branch check enforces that the checked-out code matches the environment. After a promotion, the schema fingerprints of the three databases should be identical (a hash of every schema's table and column names and types).

**Deploying.** There is no automatic deployment: Airflow reads DAGs from the working tree, so "deploying" is checking out the right branch and running the pipeline.

**Rollback.** Revert the merge commit on the branch and rerun. Bronze is never changed by dbt and gold is rebuilt on every run, so a code rollback needs no data repair; to reset a silver table, drop it and rerun (its `_created_at` values restart).

## 15. Decisions, trade-offs and known limitations

**Decision records** (context, options, decision, trade-offs):

| ADR | Decision |
|---|---|
| [0001](adr/0001-postgres-warehouse-one-server-three-databases.md) | Postgres as the warehouse: one server, one database per environment |
| [0002](adr/0002-airflow-with-dbt-in-separate-venv.md) | Airflow on Astro with dbt in its own virtual environment, one task per dbt step |
| [0003](adr/0003-s3-daily-files-and-insert-only-bronze.md) | Daily files in S3 and an insert-only bronze layer |
| [0004](adr/0004-simulated-clock.md) | A simulated clock: the run date minus 3,290 days |
| [0005](adr/0005-weather-for-state-capitals.md) | Weather from Open-Meteo for the 27 state capitals only |
| [0006](adr/0006-silver-sync-strategy-and-scd2.md) | Silver updated in place with a `sync` strategy, watermarks and SCD type 2 snapshots |
| [0007](adr/0007-gold-star-schema-with-contracts.md) | Gold as a star schema with enforced contracts |
| [0008](adr/0008-audit-job-runs-single-source.md) | `audit.job_runs` as the single record of table-level outcomes |
| [0009](adr/0009-parent-child-dags-and-branch-check.md) | A parent DAG with child DAGs, an environment parameter and a branch check |
| [0010](adr/0010-superset-own-metadata-db-and-manual-dashboard-import.md) | Superset with its own metadata database; the dashboard exported as a file and imported by hand |
| [0011](adr/0011-light-ci-and-branch-rulesets.md) | Two light CI checks and branch rulesets |

**Known limitations.**
- No lint, type checks or Python unit tests; CI covers only that the project loads and has no secrets.
- Everything runs on one laptop: the daily schedule fails if the machine is asleep at the scheduled time (rerun by hand).
- Silver `deleted` counts and gold "added" counts follow the rules in section 9: gold and seeds are rebuilt, so their "added" is the size of the rebuilt table.
- dbt failures in the summary email name the failed tables and the error from `audit.job_runs`; a failed *test* is reported as a failed task, and its details are in the task log.
- Superset reads one environment at a time, and its dashboard must be imported by hand on a fresh volume.
- Open-Meteo's free tier is for non-commercial use; the Olist dataset is non-commercial too. Cite both if you publish the project.
