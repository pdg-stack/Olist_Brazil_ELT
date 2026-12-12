# ADR 0002: Airflow on Astro with dbt in its own virtual environment, one task per dbt step

**Status:** accepted · **Date:** 2026-12

## Context
Airflow runs the pipeline and dbt does the transformations. Airflow and dbt depend on many of the same Python libraries at different versions, and the requirements say that a failure must stop the run at the right layer.

## Options considered
- **Install dbt into a separate virtual environment in the Airflow image and call it from one BashOperator per step** (chosen).
- Install dbt into Airflow's own environment: simplest, but version conflicts between the two sets of dependencies.
- **Cosmos**, which turns every dbt model into an Airflow task: finest-grained visibility, but a large extra dependency and many tasks to manage.
- Run dbt in its own container (DockerOperator): clean isolation, but Docker-in-Docker complexity on a laptop.

## Decision
The Astro `Dockerfile` creates `dbt_venv` with pinned `dbt-core` and `dbt-postgres`. `transform_olist` has one `BashOperator` per step (seed, tests, source freshness, silver run, silver tests, silver snapshots, gold run, gold tests, gold snapshots) that calls `dbt_venv/bin/dbt` with the environment's `--target`.

## Rationale
- No dependency conflicts, and pinned versions that match the local environment.
- A failure stops the run exactly at the layer or step that broke, and the Airflow UI shows which.
- One task per step is simple to read and to retry: a failed test or model can be cleared and rerun from where it stopped.

## Trade-offs
- Task granularity is the dbt step, not the model: the Airflow UI cannot show which model is slow. dbt's own results and `audit.job_runs` fill that gap.
- The image must be rebuilt to change dbt versions, and the versions must be kept the same in `pyproject.toml` and the `Dockerfile`.
- The project's `target/` and `logs/` folders are written by the container into the shared project folder.
