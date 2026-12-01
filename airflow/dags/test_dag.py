
from airflow.sdk import dag, task, Connection
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from pendulum import datetime, duration
import requests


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

    # Define tasks
    @task.python
    def db_connect(**context):

        # Set the connection credentials in the env file at ../airflow/.env
        hook = PostgresHook(postgres_conn_id="warehouse_db")
        records = hook.get_records("SELECT current_user, current_database()")
        print("Db connected successfully")
        return records


    @task.bash
    def run_dbt_test() -> str:
        
        DBT_PATH = "/usr/local/airflow/dbt_venv/bin/dbt"
        DBT_PROJECT_DIR = "/usr/local/airflow/include/transformations_dbt"

        print("Checking dbt version at the venv path: ", DBT_PATH)
        return f"{DBT_PATH} --version"

    dbt_check = run_dbt_test()
    records = db_connect()

    dbt_check >> records


# Instantiate the Dag
test_dag()
