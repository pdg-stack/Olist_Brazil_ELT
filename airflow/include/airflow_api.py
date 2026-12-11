"""Read DAG run and task instance metadata from Airflow's REST API (v2).

Airflow 3 does not let tasks read its metadata database directly; the REST API is the
supported way. The API server is reached by its compose service name.

    AIRFLOW_API_URL   optional, defaults to http://api-server:8080 (the Astro local setup)

Authentication: the local Astro setup treats every caller as admin
(AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_ALL_ADMINS), and its /auth/token endpoint hands out a
token without credentials. A deployment with real users would need a login step here.
"""

import os

import requests

DEFAULT_API_URL = "http://api-server:8080"


def get_session():
    """Return (session, base_url) for the Airflow API, with a bearer token when one is offered."""
    base_url = os.environ.get("AIRFLOW_API_URL", DEFAULT_API_URL).rstrip("/")
    session = requests.Session()
    try:
        response = session.get(f"{base_url}/auth/token", timeout=10)
        if response.ok and "access_token" in response.text:
            session.headers["Authorization"] = f"Bearer {response.json()['access_token']}"
    except requests.RequestException:
        pass                      # no token on offer; try the API without one
    return session, base_url


def read_dag_runs(dag_runs):
    """Return {dag_id: {"run": dict or None, "tasks": [dict]}} for the given DAG runs.

    dag_runs: {dag_id: dag_run_id}. "run" is None when that run was never created (for
    example a child DAG the parent never triggered). Each task dict has task_id, map_index,
    state, try_number, start_date, end_date and duration (seconds).
    Raises requests.HTTPError for any answer other than 200 or 404.
    """
    session, base_url = get_session()
    result = {}
    try:
        for dag_id, run_id in dag_runs.items():
            api = f"{base_url}/api/v2/dags/{dag_id}/dagRuns/{run_id}"
            response = session.get(api, timeout=30)
            if response.status_code == 404:
                result[dag_id] = {"run": None, "tasks": []}
                continue
            response.raise_for_status()
            tasks = session.get(f"{api}/taskInstances", params={"limit": 1000}, timeout=30)
            tasks.raise_for_status()
            result[dag_id] = {"run": response.json(), "tasks": tasks.json()["task_instances"]}
    finally:
        session.close()
    return result
