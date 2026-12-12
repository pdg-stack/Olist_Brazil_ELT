# ADR 0007: Gold as a star schema with enforced contracts

**Status:** accepted · **Date:** 2026-12

## Context
Gold feeds a dashboard and ad hoc questions. It needs clear definitions (revenue, late, retention), correct totals when several things join, and a structure that can be drawn and understood.

## Options considered
- **A star schema (dimensions and facts, a "fact constellation") plus KPI tables, with dbt model contracts** (chosen).
- One wide table for everything: easy to chart, but it mixes grains (order, item, payment, review), which repeats rows and double-counts totals.
- A snowflake schema: less repetition in dimensions, but more joins for little benefit at this size.
- Only aggregated KPI tables: fast dashboards, but cannot be re-sliced.

## Decision
Gold has four dimensions, five facts and seven KPI tables (see the architecture document). Dimensions and facts have an enforced contract in `schema.yml`: every column and its type is declared, and primary and foreign keys are created in Postgres. `fct_orders` is order-grain and wide (items, payments, reviews and weather already summed), which the dashboard uses directly.

## Rationale
- Each rule (for example `is_late`) is defined once, in one model, and reused everywhere.
- Facts keep their own grain, so sums stay correct; items, payments and reviews are summed to order level before they are joined.
- Keys and contracts make the schema self-documenting (it can be drawn as an ERD) and make accidental column changes fail loudly.

## Trade-offs
- A contract must list every column and its type; adding a column means editing `schema.yml` too.
- Rebuilding one parent table alone (for example `dim_seller`) drops the foreign keys pointing at it until its facts are rebuilt; select `model+` to include them.
- Unconstrained `numeric` columns trigger a dbt warning about rounding; they do not round in Postgres.
