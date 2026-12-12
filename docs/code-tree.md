# Code tree

An annotated map of the repository: one line per important file or folder. Checked against the repository on 2026-12-12. Regenerate it each sprint.

## Top level

```
Olist_Brazil_ELT/
├── README.md                  Project overview and quick start
├── pyproject.toml, uv.lock    Local Python environment (managed with uv)
├── .python-version            Pinned Python version
├── .env.example               Template for the secrets file (values left empty; the real .env is git-ignored)
├── docker-compose.yml         Warehouse Postgres, Superset and Superset's own metadata Postgres
├── .github/workflows/ci.yml   CI on pull requests to staging and main: project-loads and secret-scan
├── airflow/                   Astro Airflow project: DAGs, loader code and the dbt project
├── warehouse/                 Startup SQL and shell scripts for the warehouse database
├── superset/                  Superset image and configuration
├── scripts/                   Scripts and notebooks run from the laptop
├── docs/                      Architecture, decision records, diagram, guides, screenshots and the requirements (docs/prd/)
└── data/                      Local CSV files (git-ignored): raw Kaggle files and the S3 staging copies
```

## warehouse/

```
warehouse/init/
├── 01_databases.sql           Creates analytics_dev, analytics_staging, analytics_prod
├── 02_roles.sh                Creates the roles and their permissions; reads passwords from environment variables
└── include/schemas.sql        Creates the bronze, seeds, silver, gold, snapshots and audit schemas, and the audit.job_runs table, in each database
```

## airflow/

```
airflow/
├── Dockerfile                 Airflow image plus an isolated virtual environment holding dbt
├── docker-compose.override.yml  Mounts the repo's .git folder (read-only) into the scheduler so the daily DAG can check the git branch
├── packages.txt               System (apt) packages for the image, such as git
├── .astro/                    Astro CLI settings (fixed Postgres port 5434) and its DAG integrity test
├── requirements.txt           Python packages for Airflow itself
├── .env.example               Template for Airflow's environment (connections, bucket name, dbt settings)
├── dags/
│   ├── ingest_olist_bronze.py Loads the Olist CSVs from S3, the state capitals and hourly weather into bronze
│   ├── daily_pipeline.py      Parent DAG (daily): checks the git branch matches the environment, then triggers ingest, transform and Superset refresh in order
│   ├── transform_olist.py     Runs dbt in its virtual environment for the chosen environment, one task per step (seeds, silver, gold, tests, snapshots)
│   ├── refresh_superset.py    Checks Superset points at this environment, re-syncs the dashboard's datasets and checks every chart's query
│   ├── test_dag.py            Smoke test: dbt installed and warehouse reachable
│   └── test_s3_dag.py         Smoke test: Airflow can read the S3 bucket
├── include/                   Code shared by the DAGs
│   ├── bronze_loader.py       Table definitions and loaders for the S3 files and the state capitals
│   ├── weather_loader.py      Fetches hourly weather from Open-Meteo and inserts it into bronze
│   ├── helper.py              Maps the real run date to the simulated date (a 3,290-day shift), an environment to its database and required git branch, and reads the checked-out branch
│   ├── job_log.py             Writes each ingestion task's outcome per table to audit.job_runs
│   ├── superset_client.py     Logs in to the Superset API and lists a dashboard's datasets and charts
│   ├── summary.py             Builds the daily summary email: tables per layer (from audit.job_runs), DAG and task figures, and failures
│   ├── airflow_api.py         Reads DAG run and task instance details from Airflow's REST API
│   └── transformations_dbt/   The dbt project (see below)
└── tests/check_dags_load.py   CI check: every DAG file imports without errors
```

## airflow/include/transformations_dbt/ (dbt project)

```
transformations_dbt/
├── dbt_project.yml            Project settings: silver builds incrementally, gold as tables, each in its own schema
├── profiles.yml               Connection targets (dev, staging, prod); every value comes from environment variables
├── packages.yml               dbt packages (dbt_utils, used for the date spine and extra tests)
├── macros/
│   ├── generate_schema_name.sql  Makes models land in plain schemas such as silver and gold
│   ├── sync_strategy.sql      Watermark columns, and the insert/update/delete strategy silver uses (logs exact counts to audit)
│   ├── audit_log.sql          Writes one audit.job_runs row per table dbt builds, when dbt runs inside Airflow
│   ├── cast_nullable.sql      Turns empty text into NULL, then casts to the target type
│   ├── dedup_latest.sql       Keeps the most recently loaded row per business key
│   ├── br_region.sql          Maps a Brazilian state code to its macro-region
│   ├── local_date_from_utc.sql  Converts a UTC timestamp to the local calendar date for a time zone
│   └── precip_band.sql        Buckets daily rainfall into dry, light or heavy
├── models/
│   ├── sources/sources.yml    Declares the bronze tables as sources, with freshness rules
│   ├── silver/                Cleaned bronze, updated in place with _created_at and _updated_at
│   │   ├── customers, sellers, products, geolocation
│   │   ├── orders, order_items, order_payments, order_reviews
│   │   ├── weather_observations, state_capitals
│   │   ├── top_order_cities   Cities covering the top 75% of orders, calculated from orders and customers
│   │   └── schema.yml         Tests for every silver model
│   └── gold/                  Business-ready tables
│       ├── dim_customer, dim_seller, dim_product, dim_date
│       ├── fct_orders, fct_order_items, fct_payments, fct_reviews, fct_weather_daily
│       ├── kpi_daily_sales, kpi_monthly_delivery_by_state, kpi_delivery_by_precipitation,
│       │   kpi_seller_scorecard, kpi_monthly_customers,
│       │   kpi_customer_monthly, kpi_cohort_monthly
│       └── schema.yml         Tests for every gold model; contracts and keys on dimensions and facts
├── seeds/                     Small CSV lookup tables loaded by dbt seed into the seeds schema (see next section)
├── tests/
│   ├── generic/column_not_before.sql         Reusable test: one date must not come before another
│   └── assert_payments_match_order_total.sql Warns when an order's payments differ from items plus freight by more than 1 BRL
├── snapshots/snapshots.yml    SCD type 2 history for dim_seller, dim_product, orders and order_reviews
└── analyses/                  Reserved for ad hoc analysis queries (not built yet)
```

### Where each seed comes from

dbt seeds are small CSV files kept in version control. Only one of them comes from the Olist dataset. **The other five were written by hand for this project from public knowledge about Brazilian retail and business practice. They are not downloaded from any dataset and have not been checked against an official source, so treat their content as assumptions to review.**

| Seed file | Origin | What it contains | Used by |
|---|---|---|---|
| `product_category_name_translation.csv` | **Kaggle: the Olist dataset itself** (`olistbr/brazilian-ecommerce`), copied unchanged from `data/raw/` | Portuguese product category to English name | `dim_product`, silver test on `products` |
| `br_holidays.csv` | **Created for this project.** Brazilian national holidays, Carnival, Good Friday, Corpus Christi (dates derived from Easter), plus Black Friday, Mother's Day, Father's Day and Valentine's Day, for 2016 to 2018 | Date, holiday name, holiday type | `dim_date`, `kpi_daily_sales` |
| `order_status.csv` | **Created for this project** from the order statuses in the Olist data and general e-commerce practice | Funnel stage, whether the status is final, whether it counts as revenue | `fct_orders` |
| `payment_type.csv` | **Created for this project** from the payment types in the Olist data and general knowledge of Brazilian payment methods | Whether the method is prepaid and whether it settles instantly | `fct_payments` |
| `review_score_bucket.csv` | **Created for this project**, using an NPS-style grouping | Score 1 to 5 to detractor, neutral or promoter | `fct_reviews` |
| `product_category_group.csv` | **Created for this project.** Each English category assigned to a broader group by judgment; includes the two categories the translation file is missing | Category to category group | `dim_product` |

The `seeds` schema is filled only by `dbt seed`. Two lookups that might look like seeds are not: `state_capitals` is ingested by Airflow into `bronze` from a public Brazilian municipalities dataset, and `top_order_cities` is a silver model calculated by dbt.

## Other folders

```
scripts/
├── stage_data_s3.py           Downloads the dataset from Kaggle, splits it by day and uploads it to S3
├── stack.ps1                  Starts, stops or shows the status of the whole local stack (compose and Astro) without deleting data
├── capture_screenshots.py     Captures the diagram PNG and the dashboard screenshots with Playwright (run with uv run --with playwright)
├── change_seller_in_s3.py     Uploads a one-row sellers file with a changed city, to create history for the snapshots
└── notebooks/01_eda_olist.ipynb  Exploratory analysis that informed the partitioning and weather decisions

superset/
├── Dockerfile                 Superset image with the Postgres driver added
├── superset_config.py         Superset settings; reads secrets from the environment
└── dashboards/                Exported dashboards: olist_brazil_dashboard.zip (import it in Superset; the database password is not included)

docs/
├── architecture.md            The full system design: components, data flow, scripts, warehouse, Airflow, dbt, security, failure handling
├── adr/                       Architecture decision records: README.md (index) and 0001 to 0011, one per major technology choice
├── diagrams/                  architecture.json (source), architecture.html (interactive) and architecture.png (used in the docs)
├── screenshots/               Dashboard screenshots used in the README (refreshed with scripts/capture_screenshots.py)
├── bronze_ingestion.md        How data is loaded into bronze, and how to troubleshoot it
├── superset_dashboard.md      Importing the dashboard, choosing the environment it shows, and what the refresh DAG does
├── aws_s3_setup.md            How to create the private S3 bucket, the IAM users and the keys
├── code-tree.md               This file
└── prd/                       Product requirement document and the Olist dataset reference brief
```
