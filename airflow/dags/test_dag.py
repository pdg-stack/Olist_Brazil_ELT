"""Smoke test for the Airflow setup: dbt in its venv and the warehouse connection."""

from airflow.sdk import dag, task
from airflow.providers.postgres.hooks.postgres import PostgresHook
from pendulum import datetime, duration


default_args = {
    "owner": "data_team",
    "retries": 0,
    "retry_delay": duration(minutes=5),
}


# Define the basic parameters of the Dag, like schedule and start_date
@dag(
    start_date=datetime(2026, 12, 1, tz="Asia/Kolkata"),
    default_args=default_args,
    schedule=None,
    catchup=False,
    tags=["test"],
)
def test_dag():
    """Check the dbt install first, then connect to the warehouse."""

    # Define tasks
    @task.python
    def warehouse_db_connect(**context):
        """Return the user and database seen through the warehouse_db connection."""

        # Set the connection credentials in the env file at ../airflow/.env
        hook = PostgresHook(postgres_conn_id="warehouse_db")
        records = hook.get_records("SELECT current_user, current_database()")
        print("Db connected successfully")
        return records


    @task.bash
    def run_dbt_test() -> str:
        """Return the shell command that prints the dbt version from its venv."""
        DBT_PATH = "/usr/local/airflow/dbt_venv/bin/dbt"

        print("Checking dbt version at the venv path: ", DBT_PATH)
        return f"{DBT_PATH} --version"

    dbt_check = run_dbt_test()
    records = warehouse_db_connect()

    dbt_check >> records


# Instantiate the Dag
test_dag()
