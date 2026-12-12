# ADR 0008: `audit.job_runs` as the single record of table-level outcomes

**Status:** accepted · **Date:** 2026-12

## Context
After a run, "what changed, and what failed?" should be answered from one place. Airflow's metadata knows tasks, not tables or row counts; dbt's result files hold only the last command.

## Options considered
- **One audit table written by both ingestion and dbt, one row per table per task try** (chosen).
- Read Airflow's task states only: no table or row detail.
- Keep dbt's `run_results.json` per step and parse it: workable, but files are overwritten and the format is dbt's.
- A separate observability tool: more capable, but another system to run.

## Decision
Ingestion tasks write a `started` row and then close it as `success` or `failed`. dbt, when running inside Airflow, writes its rows itself: silver writes exact counts in the same statement as its change; an `on-run-end` hook writes seeds, gold, snapshots and failures. The primary key is (task instance id, schema, table); a retry has a new task instance id, so every attempt keeps its own row. The summary email reads this table for its per-layer figures.

## Rationale
- One query answers per-table success, failure and rows touched for any layer.
- The audit row for a silver table commits together with its data, so they can never disagree.
- Failures carry the actual error message, and tries are kept.

## Trade-offs
- The dbt role needs permission to insert into `audit.job_runs` (granted in the warehouse init scripts).
- Counts mean different things by layer: exact for silver, rebuilt size for seeds and gold, new and closed versions for snapshots.
- Failed dbt *tests* are not tables, so they appear through the Airflow task state rather than in the audit table.
