# ADR 0010: Superset with its own metadata database; the dashboard exported as a file and imported by hand

**Status:** accepted · **Date:** 2026-12

## Context
Superset needs a database for its own state (users, dashboards, saved connections). The dashboard is built in the UI, so it must be kept in version control somehow, and the database connection differs per environment.

## Options considered
- **Superset with its own Postgres container; the dashboard exported as a zip and imported manually** (chosen).
- Keep Superset's metadata in a fourth database on the warehouse server: one container fewer, but dashboards share fate with the warehouse and its resets.
- Automate the import with the Superset CLI or API on every fresh volume: no manual step, but extra code to handle the database password and repeat runs.
- Define the dashboard only in code: not realistic for a visual dashboard.

## Decision
Superset 6.1 runs from a custom image (`superset/Dockerfile`, with the Postgres driver) next to its own metadata Postgres (port 5435). The dashboard lives in `superset/dashboards/olist_brazil_dashboard.zip`, exported without passwords, and is imported by hand ([superset_dashboard.md](../superset_dashboard.md)). Superset points at one environment at a time; its connection is named `warehouse_db_<environment>`, and the `refresh_superset` DAG uses that name to skip other environments.

## Rationale
- Dashboards survive warehouse resets because they are stored separately.
- The export is a reviewable, restorable file in the repository; nothing needs to run on startup.
- A manual import happens rarely (a fresh volume), so automating it was not worth the extra code.

## Trade-offs
- On a fresh volume someone must import the zip and type the database password.
- Only one environment is visible at a time; switching is a manual edit of the connection (and its name).
- The dashboard note and chart titles are static text; they do not change when the connection does.
