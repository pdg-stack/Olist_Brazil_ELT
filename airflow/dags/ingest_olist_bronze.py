"""Ingest Olist and weather data into analytics_dev, up to the simulated date.

Order of work: append the Olist CSVs from S3 into bronze, load the state capitals from a
public GitHub dataset into bronze (first run only), then fetch hourly weather for those
capitals into bronze.
"""

import os

from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.sdk import Param, dag, task
from airflow.exceptions import AirflowSkipException
import pandas as pd
from pendulum import datetime, duration
import time

from include.helper import get_cutoff, env_db_mapping
from include.bronze_loader import S3_TABLES_DICT, ensure_table, load_file, select_new_keys, capitals_table_exists, fetch_capitals, create_capitals
from include.weather_loader import ensure_weather_table, next_start_date, fetch_hourly, insert_weather
from include.job_log import job_run


@dag(
    start_date=datetime(2026, 12, 1, tz="Asia/Kolkata"),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    default_args={"owner": "data_team", "retries": 2, "retry_delay": duration(minutes=5)},
    params={"run_date": Param(None, type=["null", "string"]),
            "environment": Param(
                                default="dev",
                                type="string",
                                enum=["dev", "staging", "prod"],
                                title="Target Environment",
                                description="Select the environment to deploy or run against.",
                            ),
            },
    tags=["extract"],
)
def ingest_olist_bronze():
    """Load the S3 tables in parallel, then the state capitals, then the weather."""

    @task
    def load_s3_table(table: str, **context):
        """Load one table's new files and record the outcome in audit.job_runs."""
        spec = S3_TABLES_DICT[table]
        bucket = os.environ["S3_BUCKET_NAME"]
        prefix = os.environ["S3_PREFIX"]
        cutoff = get_cutoff(context["params"]["run_date"]) 
        environment = context["params"]["environment"]
        conn = None

        try:
            s3_hook = S3Hook(aws_conn_id="aws_s3")
            conn = PostgresHook(postgres_conn_id="warehouse_db", database = env_db_mapping(environment)).get_conn()
            ensure_table(conn, table, spec["columns"])

            with job_run(conn, context, "bronze", table) as counts:
                keys = select_new_keys(
                    conn, s3_hook, bucket, prefix, table, spec["split_by_date"], cutoff
                )
                for key in keys:
                    counts["inserted"] += load_file(
                        conn, s3_hook, bucket, key, table,
                        spec["columns"], str(context["ti"].id),
                    )
                # raise ValueError("testing the failure path")
        finally:
            if conn is not None:
                conn.close()

        
    @task
    def generate_state_capitals(**context):
        """Create bronze.state_capitals on the first run; skip once it exists."""
        table = "state_capitals"
        environment = context["params"]["environment"]
        conn = None

        try:
            conn = PostgresHook(postgres_conn_id="warehouse_db", database = env_db_mapping(environment)).get_conn()
            if capitals_table_exists(conn):
                raise AirflowSkipException(f"Table bronze.{table} exists; skipping task.")

            df_capitals = fetch_capitals()
            with job_run(conn, context, "bronze", table) as counts: 
                counts["inserted"] = create_capitals(conn, df_capitals, str(context["ti"].id))
                # raise ValueError("testing the failure path")

        finally:
            if conn is not None:
                conn.close()


    @task(trigger_rule="none_failed")
    def load_hourly_weather(**context):
        """Load missing hourly weather for every capital, up to the cutoff + 1 day.

        Runs even when the capitals task is skipped. Each capital is committed as soon
        as it is loaded, so a failure part-way keeps the capitals already done and the
        next try continues from the first one still missing. The whole task is recorded
        as one row in audit.job_runs.
        """
        table = "weather_observations"
        capitals_df = pd.DataFrame()
        cutoff = get_cutoff(context["params"]["run_date"])
        environment = context["params"]["environment"]
        conn = None

        try:
            conn = PostgresHook(postgres_conn_id="warehouse_db", database = env_db_mapping(environment)).get_conn()
            ensure_weather_table(conn)

            with conn.cursor() as cursor:
                cursor.execute("""
                    SELECT * FROM bronze.state_capitals
                    ORDER BY state
                """)
                rows = cursor.fetchall()
                columns = [col[0] for col in cursor.description]
                capitals_df = pd.DataFrame(rows, columns=columns)

            with job_run(conn, context, "bronze", table, partial_commits=True) as counts:
                for row in capitals_df.itertuples(index=False):
                    start_date = next_start_date(conn, row.state)
                    end_date = cutoff + duration(days=1)
                    if start_date > end_date:
                        continue
                    
                    source_key = f"open-meteo/{row.state}/{start_date}_{end_date}"

                    hourly_rows = fetch_hourly(row.latitude, row.longitude, start_date, end_date)   
                    inserted = insert_weather(conn, hourly_rows, row.state, row.city, row.latitude, row.longitude, source_key, str(context["ti"].id))
                    conn.commit()  # keep this capital even if a later one fails
                    counts["inserted"] += inserted
                    # raise ValueError("testing the failure path")
                    
                    # Deliberate delay to stay under open-meteo API rate limit 
                    time.sleep(10)

        finally:
            if conn is not None:
                conn.close()   

    
    #  Triggers parallel instances of this task for all tables in the dict
    s3_data = load_s3_table.expand(table=list(S3_TABLES_DICT))
    state_capitals = generate_state_capitals()
    weather = load_hourly_weather()

    s3_data >> state_capitals >> weather


ingest_olist_bronze()