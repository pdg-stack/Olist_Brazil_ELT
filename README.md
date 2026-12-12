# Olist Brazil ELT

A hands-on ELT project on the public **Olist Brazilian e-commerce dataset** (about 100,000 orders, 2016 to 2018). Daily files in S3 are loaded into a Postgres warehouse, enriched with hourly weather, transformed with dbt into a tested star schema, orchestrated by Airflow across three environments (dev, staging, prod) and shown in a Superset dashboard.

It answers questions such as: revenue by state and month, how often deliveries are late and whether heavy rain on the way delays them, review scores, and how many customers come back (cohort retention).

![Architecture](docs/diagrams/architecture.png)

![Dashboard](docs/screenshots/dashboard_overview.png)

*The dashboard, captured against the staging database. The latest month is partial because the pipeline replays history on a simulated clock.*

## How it works

1. **Extract:** the dataset is split into daily files and uploaded to a private S3 bucket (`scripts/stage_data_s3.py`).
2. **Load:** the `ingest_olist_bronze` DAG appends new files to `bronze` (raw, insert-only) and loads hourly weather for the 27 state capitals.
3. **Transform:** the `transform_olist` DAG runs dbt: seeds, then `silver` (typed, de-duplicated, updated in place with change tracking), snapshots (history) and `gold` (dimensions, facts and KPIs), with tests after every layer.
4. **Serve and watch:** Superset reads `gold`; the daily summary email and `audit.job_runs` report what every run did.

A parent DAG, `daily_pipeline`, runs the three stages in order for the chosen environment. The pipeline's "today" is the real date minus 3,290 days, so each real day adds one simulated day of data. Details: [docs/architecture.md](docs/architecture.md).

## Tech stack

| Area | Technology |
|---|---|
| Warehouse | PostgreSQL 16 (one server, databases `analytics_dev`, `analytics_staging`, `analytics_prod`) |
| Orchestration | Apache Airflow 3.4 on Astro Runtime 3.4, in Docker |
| Transformation | dbt-core 1.12.7 with dbt-postgres 1.11.0 and dbt_utils, in its own virtual environment inside the Airflow image |
| Storage | AWS S3 (private bucket), two IAM users (write, read) |
| Dashboard | Apache Superset 6.1 with its own Postgres |
| Weather | Open-Meteo archive API |
| Language and tooling | Python 3.14, `uv`, PowerShell scripts |
| CI | GitHub Actions (`project-loads`, `secret-scan`), branch rulesets |

## Quick start

You need Docker Desktop, [uv](https://docs.astral.sh/uv/), the [Astro CLI](https://www.astronomer.io/docs/astro/cli/install-cli), Google Chrome (for screenshots only) and PowerShell.

```powershell
# 1. Python environment (also installs dbt for running it on your laptop)
uv sync

# 2. Settings: copy the templates and fill in the values (never commit the real files)
Copy-Item .env.example .env
Copy-Item airflow\.env.example airflow\.env

# 3. AWS: create the bucket and keys with docs/aws_s3_setup.md, then stage the data
uv run python scripts/stage_data_s3.py download process upload

# 4. dbt packages (once, so the Airflow containers can see them)
$p = "airflow/include/transformations_dbt"
uv run --env-file .env dbt deps --project-dir $p --profiles-dir $p

# 5. Start everything: warehouse and Superset first, then Airflow
.\scripts\stack.ps1 start
```

Then open Airflow at http://localhost:8080 (no login locally), switch the DAGs on once (new DAGs start paused), and trigger **`daily_pipeline`** with `environment` set to `dev`. The first run loads everything up to the simulated date and takes a while. Superset is at http://localhost:8088; import the dashboard with [docs/superset_dashboard.md](docs/superset_dashboard.md).

Useful commands:

```powershell
.\scripts\stack.ps1 status      # containers of both projects
.\scripts\stack.ps1 stop        # stops everything and keeps all data
```

The warehouse is on `localhost:5433`. The pipeline checks that your git branch matches the environment (`dev`, `staging`, `main` for dev, staging, prod), so switch branches before running another environment.

## Running the checks

- **dbt tests** (need data in the chosen database):
  ```powershell
  $p = "airflow/include/transformations_dbt"
  uv run --env-file .env dbt test --project-dir $p --profiles-dir $p --target dev
  ```
  The daily pipeline also runs them after every layer.
- **CI** runs on every pull request to `staging` and `main`: `dbt parse` plus an import check of every DAG (`project-loads`), and a secret scan (`secret-scan`). The DAG check needs Linux, so it runs there.
- Airflow's UI lists any DAG that fails to import.

## Documentation

| Document | What is in it |
|---|---|
| [docs/architecture.md](docs/architecture.md) | The full system design: components, data flow, scripts, warehouse, Airflow, dbt, security, failure handling |
| [docs/adr/](docs/adr/) | One decision record per major technology choice, with options and trade-offs |
| [docs/diagrams/](docs/diagrams/) | The architecture diagram (HTML, PNG and its source) |
| [docs/bronze_ingestion.md](docs/bronze_ingestion.md) | How data is loaded into bronze and how to troubleshoot it |
| [docs/superset_dashboard.md](docs/superset_dashboard.md) | Importing the dashboard and choosing the environment it shows |
| [docs/aws_s3_setup.md](docs/aws_s3_setup.md) | Creating the S3 bucket, IAM users and keys, and staging the data |
| [docs/code-tree.md](docs/code-tree.md) | An annotated map of every important file and folder |
| [docs/prd/](docs/prd/) | The original requirements and the build steps |

## Repository layout

```text
airflow/      Astro project: DAGs, loader code and the dbt project (airflow/include/transformations_dbt)
warehouse/    Startup SQL and shell scripts for the warehouse database (databases, roles, schemas)
superset/     Superset image, configuration and the exported dashboard
scripts/      Laptop scripts: staging data to S3, the stack start/stop script, screenshot capture
docs/         Documentation (see above)
```

## Data and licences

The Olist dataset is published on [Kaggle](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce) for non-commercial use; review its terms before redistributing data. Weather comes from the free tier of [Open-Meteo](https://open-meteo.com/), which is also for non-commercial use; cite both if you publish this project. The raw data is not stored in this repository.
