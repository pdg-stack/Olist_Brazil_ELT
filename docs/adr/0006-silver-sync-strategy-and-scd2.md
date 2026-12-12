# ADR 0006: Silver updated in place with a `sync` strategy, watermarks and SCD type 2 snapshots

**Status:** accepted · **Date:** 2026-12

## Context
Silver should hold one clean row per business key, and the project wants an honest answer to "when was this row created, and when did it last change?", plus history for attributes that change, such as a seller's city. dbt's built-in strategies either rebuild a table (losing any record of change) or merge without ever deleting.

## Options considered
- **A custom incremental strategy, `sync`, that deletes, updates and inserts only what differs, with `_created_at` and `_updated_at` columns** (chosen), plus snapshots for history.
- Rebuild silver as a full table on every run: simplest, but every row looks newly created and nothing is ever recorded as changed.
- dbt's `merge` strategy: updates and inserts, but never removes rows that disappeared.
- Type 2 history inside silver itself: possible, but mixes "current state" and "history" in one table.

## Decision
Silver models are `incremental` with `incremental_strategy: sync` (`macros/sync_strategy.sql`). The model returns the full current picture; one statement deletes missing keys, updates changed values and inserts new keys, and records the exact counts in `audit.job_runs`. Unchanged rows are not touched, so their watermarks stay true. Silver has `full_refresh: false` and `on_schema_change: fail`. Four snapshots (SCD type 2) keep history: `dim_seller` and `dim_product` (by column values) and `orders` and `order_reviews` (by `_updated_at`).

## Rationale
- The watermarks are real: `_updated_at` moves only when a value changes, so it can drive snapshots and answer audit questions.
- Exact insert, update and delete counts come for free, and feed the summary email.
- Deletions are supported, with a guard: an empty query result deletes nothing, because that is far more likely to be a broken load than a real mass delete.

## Trade-offs
- A custom strategy is code to maintain, and it depends on how dbt calls incremental strategies.
- Disabling full refresh protects the watermarks but means a changed column list must be handled by hand (alter or drop the table).
- Snapshots only see what exists when they run: two changes between runs show up as one.
