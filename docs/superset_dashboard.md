# The Superset dashboard

The dashboard **Olist Brazil E-commerce** (slug `olist-brazil`) is stored as an export in `superset/dashboards/olist_brazil_dashboard.zip`. It holds 15 charts on 8 datasets from the `gold` schema and one saved database connection. The export contains **no passwords**. Superset keeps its own state in its metadata database (port 5435), so a normal restart keeps the dashboard; this guide is for a fresh Superset volume, or for moving to another machine.

![The dashboard](screenshots/dashboard_overview.png)

*Screenshot taken against the staging database. Refresh it with `uv run --with playwright python scripts/capture_screenshots.py dashboard`.*

## Importing the dashboard on a fresh Superset

You need the stack running (`.\scripts\stack.ps1 start`) and the gold tables built for the environment you want to look at.

1. Open http://localhost:8088 and log in with `SUPERSET_APP_ADMIN_USER` and `SUPERSET_APP_ADMIN_PASSWORD` from the root `.env`.
2. Go to **Dashboards**, click the **import** icon (upload arrow) above the list, and choose `superset/dashboards/olist_brazil_dashboard.zip`.
3. Superset asks for the database password. Enter the `SUPERSET_PASSWORD` value from the root `.env` (the password of the read-only `superset_user`), and import.
4. Open **Settings → Database Connections** and check the imported connection: host `warehouse_db`, port `5432` (the container-side port, not 5433), user `superset_user`, and the database of the environment you want.
5. Open the dashboard and check that all charts load.

## Choosing which environment the dashboard shows

Superset reads **one environment at a time**: the one its database connection points at. To switch:

1. **Settings → Database Connections →** edit the connection.
2. Change the database name in the SQLAlchemy URI (`analytics_dev`, `analytics_staging` or `analytics_prod`).
3. **Rename the connection to `warehouse_db_<environment>`** (for example `warehouse_db_prod`). This name is what the `refresh_superset` DAG compares with the run's `environment`; if they differ, the DAG skips itself with a message instead of failing.

All three databases have identical tables and columns, so every chart works against any of them.

## The account used by Airflow

The `refresh_superset` DAG calls Superset's REST API. Create a user for it in **Settings → List Users** (the Admin role works; a narrower role is better if it can still refresh datasets and read charts) and put its login in `airflow/.env`:

```text
SUPERSET_URL=http://host.docker.internal:8088
SUPERSET_API_USER=...
SUPERSET_API_PASSWORD=...
SUPERSET_DASHBOARD_SLUG=olist-brazil
```

Restart Airflow after changing `airflow/.env` (`.\scripts\stack.ps1 restart`).

## What the DAG does

`refresh_superset` runs at the end of every pipeline run:

1. `check_env_db`: skips the rest if the connection name does not match the run's environment.
2. `refresh_datasets`: re-syncs each dataset's columns from the warehouse, so new dbt columns become visible.
3. `check_dashboard_charts`: runs every chart's query and fails if one errors or returns no rows.

Superset has no result cache in this project, so charts always show live data; there is nothing to warm up.

## Updating the saved export

After changing the dashboard in the UI: **Dashboards →** select it **→ Export**, and replace `superset/dashboards/olist_brazil_dashboard.zip` in the repository. Then refresh the screenshots with `scripts/capture_screenshots.py`.

## What is on the dashboard

| Area | Charts |
|---|---|
| Headline numbers | Revenue, orders, late delivery rate, average review score |
| Revenue | Monthly revenue; revenue by customer state (top 15) |
| Delivery | Late rate by month; late rate by customer state; late rate by rain on the delivery day; late rate by heavy-rain days in transit (0 to 10) |
| Customers | Review score distribution; new versus returning customers |
| Retention | Cohort retention heatmap (months after first order); customers per cohort table |
| Sellers | Top 15 sellers by revenue |

A **Customer state** filter applies to the charts whose datasets have that column. The latest month is partial because of the simulated clock.
