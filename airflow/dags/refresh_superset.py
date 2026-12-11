"""Refresh the Superset dashboard's datasets and check that every chart still works.

Triggered by daily_pipeline after the dbt transformation. Superset has no result cache in
this project, so charts always read live data and there is nothing to warm up. What can go
stale is each dataset's column list, and a schema change can break a chart. So:

    check_env_db            skip the rest if Superset is connected to another environment
    refresh_datasets        re-sync each dataset's columns from the warehouse
    check_dashboard_charts  run every chart's query; fail if one errors or returns no rows

Superset points at one environment at a time; its connection is changed by hand. Name that
connection warehouse_db_<environment> (for example warehouse_db_staging), so the first task
can tell which environment the dashboard reads.
"""

from airflow.exceptions import AirflowFailException, AirflowSkipException
from airflow.sdk import Param, dag, task
from pendulum import datetime, duration

from include.superset_client import get_dashboard_items, get_session_from_env

MAX_DETAIL_CHARS = 150


@dag(
    start_date=datetime(2026, 12, 1, tz="Asia/Kolkata"),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    default_args={"owner": "data_team", "retries": 2, "retry_delay": duration(minutes=5)},
    params={
        "run_date": Param(None, type=["null", "string"]),
        "environment": Param(
            default="dev",
            type="string",
            enum=["dev", "staging", "prod"],
            title="Target Environment",
            description="Select the environment to deploy or run against.",
        ),
    },
    tags=["refresh_superset"],
)
def refresh_superset():
    """Check the connection, refresh the datasets, then check every chart."""

    @task(retries=0)
    def check_env_db(**context):
        """Skip the run unless the dashboard's datasets use this environment's connection.

        A mismatch is not an error of the pipeline (Superset is simply pointed elsewhere),
        so the remaining tasks are skipped instead of failed.
        """
        environment = context["params"]["environment"]
        session, base_url = get_session_from_env()
        try:
            datasets = get_dashboard_items(session, base_url, "datasets")
        finally:
            session.close()

        if not datasets:
            raise AirflowFailException("The dashboard has no datasets; check SUPERSET_DASHBOARD_SLUG")

        connections = {item["database"]["name"] for item in datasets}
        expected = f"warehouse_db_{environment}"
        if connections != {expected}:
            raise AirflowSkipException(
                f"Superset is connected to {sorted(connections)}, but this run is for "
                f"'{environment}' (expected '{expected}'). Refresh and chart checks skipped."
            )

    @task
    def refresh_datasets():
        """Re-sync every dataset's columns from the warehouse, so new dbt columns show up.

        Every dataset is tried; failures are collected and reported together at the end.
        A 5xx answer means Superset itself is unwell, so it is raised for Airflow to retry.
        """
        session, base_url = get_session_from_env()
        problems = []
        try:
            datasets = get_dashboard_items(session, base_url, "datasets")
            for item in datasets:
                response = session.put(
                    f"{base_url}/api/v1/dataset/{item['id']}/refresh", timeout=60
                )
                if response.status_code >= 500:
                    response.raise_for_status()
                if response.status_code != 200:
                    problems.append(
                        f"dataset {item['id']} ({item.get('table_name')}): HTTP {response.status_code} "
                        f"{response.text[:MAX_DETAIL_CHARS]}"
                    )
        finally:
            session.close()

        if problems:
            raise AirflowFailException("Dataset refresh failed: " + "; ".join(problems))
        return f"{len(datasets)} datasets refreshed"

    @task
    def check_dashboard_charts():
        """Run every chart's saved query; fail if a chart errors or returns no rows.

        Every chart is checked and all problems are listed in one error, so one run shows
        everything that broke. A 5xx answer is raised for Airflow to retry.
        """
        session, base_url = get_session_from_env()
        problems = []
        try:
            charts = get_dashboard_items(session, base_url, "charts")
            for chart in charts:
                label = f"chart {chart['id']} '{chart.get('slice_name', '')}'"
                response = session.get(
                    f"{base_url}/api/v1/chart/{chart['id']}/data/", timeout=120
                )
                if response.status_code >= 500:
                    response.raise_for_status()
                if response.status_code != 200:
                    problems.append(f"{label}: HTTP {response.status_code} {response.text[:MAX_DETAIL_CHARS]}")
                    continue
                result = response.json()["result"][0]
                if result.get("error"):
                    problems.append(f"{label}: {str(result['error'])[:MAX_DETAIL_CHARS]}")
                elif not result.get("rowcount"):
                    problems.append(f"{label}: returned no rows")
        finally:
            session.close()

        if problems:
            raise AirflowFailException(
                f"{len(problems)} of {len(charts)} charts are broken: " + "; ".join(problems)
            )
        return f"{len(charts)} charts OK"

    check_env_db() >> refresh_datasets() >> check_dashboard_charts()


refresh_superset()
