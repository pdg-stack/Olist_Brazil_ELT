# ADR 0009: A parent DAG with child DAGs, an environment parameter and a branch check

**Status:** accepted · **Date:** 2026-12

## Context
One daily run must cover ingestion, transformation and a dashboard check, for any of three environments, and the code Airflow executes must be the code of that environment. Each stage should also be runnable, debuggable and retried on its own.

## Options considered
- **A parent DAG that triggers three child DAGs, with an `environment` parameter and a git branch check** (chosen).
- One large DAG: simple, but harder to run one stage alone and the graph becomes crowded.
- Separate schedules per DAG: no single place to see a whole run, and ordering depends on timing.
- Airflow assets for data-aware scheduling: elegant, but more to learn for a three-step pipeline.

## Decision
`daily_pipeline` (schedule `@daily`, parameters `environment` and `run_date`) checks that the checked-out branch matches the environment, then triggers `ingest_olist_bronze`, `transform_olist` and `refresh_superset` in order with `wait_for_completion=True`, then builds and sends the summary email. The parameters travel through `conf`; each child declares the same parameters. Child runs get fixed ids so the summary can find them. The branch check reads `.git/HEAD` from a read-only mount.

## Rationale
- Each stage can be triggered, cleared and retried alone, with the same parameters.
- The branch check stops a prod run from the dev code (and the reverse), which matters because Airflow executes whatever is in the working tree.
- A failed child fails the parent, and the summary email still goes out.

## Trade-offs
- Trigger tasks have `retries=0`, because a child already retries its own tasks; a lost heartbeat (for example the laptop sleeping) fails the parent even if the child finishes.
- Switching environment means switching the git branch first; scheduled runs use the default `prod` (so the machine must have `main` checked out; on another branch they fail at the branch check, by design).
- The check depends on the `.git` mount in `airflow/docker-compose.override.yml`.
