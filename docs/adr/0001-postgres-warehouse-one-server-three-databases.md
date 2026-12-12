# ADR 0001: Postgres as the warehouse: one server, one database per environment

**Status:** accepted · **Date:** 2026-12

## Context
The project needs a warehouse for about 1.6 million bronze rows and the layers built on them, running on one laptop, with three environments (dev, staging, prod) that must have identical structure. It should be free, easy to run in Docker and well supported by dbt and Superset.

## Options considered
- **Postgres 16** (chosen).
- A columnar or cloud warehouse (DuckDB, BigQuery, Snowflake, Redshift): faster for large scans, but they add cost, accounts or a second engine to learn, and the data is small.
- Three separate Postgres servers, one per environment: strongest isolation, but three containers' worth of memory on a laptop.
- One database with a schema per environment: simplest, but the `bronze`, `silver` and `gold` schema names would no longer be the same in every environment.

## Decision
One Postgres 16 server (`warehouse_db`, host port 5433) with three databases, `analytics_dev`, `analytics_staging` and `analytics_prod`. Each database has the same schemas: `audit`, `bronze`, `seeds`, `silver`, `gold` and `snapshots`. The startup scripts in `warehouse/init/` create them on the first start.

## Rationale
- The data volume is small, so Postgres is fast enough and removes the need for a second technology.
- The schema names stay identical across environments, so the same dbt code and the same SQL work in each; the `environment` parameter only chooses the database.
- One server keeps memory use low; separate databases still isolate the environments' data.

## Trade-offs
- One server means one failure domain and shared resources: a heavy run in one environment slows the others.
- Postgres is row-oriented, so very large analytical scans would eventually need a different engine.
- The three databases are created by the init scripts only on a fresh volume; changes later must be applied by hand to each one.
