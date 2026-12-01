import pendulum
from airflow.sdk import dag, task, Connection

# paths in the Airflow docker container
DBT_PATH = "/usr/local/airflow/dbt_venv/bin/dbt"
DBT_PROJECT_DIR = "/usr/local/airflow/include/transformations"
DBT_PROFILES_DIR = "/usr/local/airflow/include/transformations"  # or ~/.dbt


def get_dbt_env() -> dict[str, str]:
    """Build environment variables for dbt from an Airflow connection."""
    conn = Connection.get("postgres_default")
    return {
        "DBT_PROJECT_DIR": DBT_PROJECT_DIR,
        "DBT_PROFILES_DIR": DBT_PROFILES_DIR,
        "DBT_HOST": conn.host or "",
        "DBT_PORT": str(conn.port or 5432),
        "DBT_USER": conn.login or "",
        "DBT_PASSWORD": conn.password or "",
        "DBT_DBNAME": conn.schema or "",
    }


@dag(
    start_date=pendulum.datetime(2026, 12, 1, tz="Asia/Kolkata"),
    schedule=None,
    catchup=False,
    tags=["dbt"],
)
def dbt_pipeline():
    @task.bash(env=get_dbt_env(), append_env=True)
    def dbt_run() -> str:
        return f"{DBT_PATH} run --project-dir {DBT_PROJECT_DIR} --profiles-dir {DBT_PROFILES_DIR}"

    @task.bash(env=get_dbt_env(), append_env=True)
    def dbt_test() -> str:
        return f"{DBT_PATH} test --project-dir {DBT_PROJECT_DIR} --profiles-dir {DBT_PROFILES_DIR}"

    dbt_run() >> dbt_test()


dbt_pipeline()
