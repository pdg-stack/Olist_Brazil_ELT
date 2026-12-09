# Architecture and system design

> **Status: placeholder.** This file is the agreed outline. Every section below lists what it will cover; none is written yet. Fill the sections in order, and update the status table as you go.

**Audience:** a data engineer who is new to this repository and wants to understand how every piece fits and why it was built that way.

**Related documents:** [code-tree.md](code-tree.md) (what each file is) · [aws_s3_setup.md](aws_s3_setup.md) (S3 and IAM setup) · [prd/](prd/) (requirements) · `adr/` (one decision record per major technology choice, not created yet) · `diagrams/architecture.*` (not generated yet).

## Section status

| # | Section | Status |
|---|---|---|
| 1 | Purpose and scope | Not written |
| 2 | System overview | Not written |
| 3 | End-to-end data flow | Not written |
| 4 | Source data and staging | Not written |
| 5 | Scripts | Not written |
| 6 | Warehouse and environments | Not written |
| 7 | Orchestration (Airflow) | Not written |
| 8 | Ingestion (bronze) | Not written |
| 9 | Transformation (dbt) | Not written |
| 10 | Data quality and testing | Not written |
| 11 | Serving (Superset) | Not written |
| 12 | Security | Not written |
| 13 | Failure handling and observability | Not written |
| 14 | Delivery: Git, CI/CD and rollback | Not written |
| 15 | Decisions, trade-offs and known limitations | Not written |

## 1. Purpose and scope

To cover:
- What the project is for (a hands-on ELT learning project) and what question it answers for the business.
- What is in scope and out of scope.
- The simulated clock in one paragraph: the run date is shifted back by 3,290 days so a 2016 to 2018 dataset behaves like a daily feed.

## 2. System overview

To cover:
- The architecture diagram (generate with `/archify` into `docs/diagrams/`). It must show every component: S3, Open-Meteo, Airflow, the warehouse, dbt, Superset, IAM, secrets, network boundaries, CI/CD and monitoring.
- A one-line description of each component and who talks to whom.
- A table of containers, ports and volumes (warehouse on 5433, Airflow on 8080, Superset on 8088).

## 3. End-to-end data flow

To cover:
- Source to dashboard in one pass: Kaggle, local files, S3, bronze, silver, gold, Superset.
- What one daily run does, step by step.
- Where each kind of data lives (schemas `bronze`, `seeds`, `silver`, `gold`, `snapshots`, `audit`).

## 4. Source data and staging

To cover:
- The Olist dataset: tables, grain, size, known quirks (for example reviews dated before their order).
- How the data is split into daily files and why: the partitioning rules per table, and why static tables are not split.
- The S3 layout and the reason `product_category_name_translation.csv` is kept out of S3.
- Weather: why Open-Meteo, which 14 hourly variables, why state capitals, and the time-zone handling.

## 5. Scripts

To cover each script in `scripts/`: its purpose, inputs, outputs, how to run it, and when it is safe to re-run.
- `stage_data_s3.py`: the `download`, `process` and `upload` stages.
- `change_seller_in_s3.py`: adds a one-row sellers file so the SCD type 2 snapshot has a second version to capture; why it adds a new file instead of editing `sellers.csv`.
- `notebooks/01_eda_olist.ipynb`: what the exploratory analysis decided.
- Any future one-off scripts, with the same four points.

## 6. Warehouse and environments

To cover:
- One Postgres server with `analytics_dev`, `analytics_staging`, `analytics_prod` and `superset_meta`, and why.
- The schema layout and the startup scripts in `warehouse/init/`.
- Roles and permissions per schema (extractor, dbt, Superset), and the rule that nothing depends on who created an object.
- How an environment name maps to a database, and how the dbt targets match it.

## 7. Orchestration (Airflow)

To cover:
- The Astro project layout and the Docker image, including the separate dbt virtual environment.
- The DAG design: the parent `daily_pipeline` and the children `ingest_olist_bronze`, `transform_olist` and `refresh_superset`.
- How `environment` and `run_date` travel from parent to child (`conf` replaces matching `params`).
- Concurrency (`max_active_runs`), retries, and why test tasks do not retry.
- The simulated clock in code (`include/helper.py`).

## 8. Ingestion (bronze)

To cover:
- The insert-only rule, the `_source_key` file memory, and why reloads create no duplicates.
- The S3 loader: parallel tasks per table, staging with `COPY`, one transaction per table.
- State capitals: why they belong in bronze, and the create-once behaviour.
- Weather: incremental per state, retries on the HTTP call, one commit per capital.
- The audit table `audit.job_runs` and what the `partial_commits` option changes.

## 9. Transformation (dbt)

To cover, with an example for each:
- Project layout, schema naming and the profile targets.
- Sources and freshness rules.
- Seeds: which one came from Kaggle and which were written for this project, and the column type rules.
- Silver: the `sync` incremental strategy (insert, update and delete), the `_created_at` and `_updated_at` watermarks, and why full refresh is disabled.
- Snapshots (SCD type 2): which tables, which strategy, how deletes are handled, and the real-time versus simulated-time trap.
- Gold: the star schema, the dimensions and facts, model contracts and keys, and the KPI models including the cohort tables.
- The macros and generic tests, and why each exists.

## 10. Data quality and testing

To cover:
- The layers of tests: seeds, silver, gold, and where each runs in the DAG.
- Which tests are warnings and why (known quirks of the Olist data).
- Coverage expectations and how a failing test blocks a run.

## 11. Serving (Superset)

To cover:
- The container, its own metadata database, and how it reaches the warehouse.
- The datasets and dashboards (including the cohort view), and how dashboards are exported and restored.
- Screenshots (captured automatically into `docs/screenshots/`).

## 12. Security

To cover:
- Secrets handling: `.env` files, `.env.example`, no passwords in code.
- The IAM users and policies for S3, and the private bucket.
- Database roles and the least-privilege rule per layer.
- Network boundaries between the containers and the host.

## 13. Failure handling and observability

To cover:
- What happens on a failure at each stage, and how to resume (clear the failed task, rerun from that point).
- Where to look: Airflow logs, `audit.job_runs`, dbt test results, source freshness.
- Known external failure modes, such as Open-Meteo timeouts.

## 14. Delivery: Git, CI/CD and rollback

To cover:
- Branches `main`, `staging`, `dev` and the feature branch flow.
- The GitHub Actions workflows (planned) and what each checks.
- Deploy and rollback steps per environment.

## 15. Decisions, trade-offs and known limitations

To cover:
- An index of the ADRs in `docs/adr/`, one line each.
- The big trade-offs, for example star schema plus OBTs, and incremental silver versus rebuild.
- Known limitations and the parked items list.
