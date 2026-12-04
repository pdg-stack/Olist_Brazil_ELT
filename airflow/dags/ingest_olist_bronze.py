"""Ingest Olist and weather data into analytics_dev, up to the simulated date.

Order of work: append the Olist CSVs from S3 into bronze, build the lookup
tables in seeds, then load hourly weather for the state capitals into bronze.
"""

import os

from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.sdk import Param, dag, task
from airflow.exceptions import AirflowSkipException
import pandas as pd
from pendulum import datetime, duration
import time

from include.sim_clock import get_cutoff
from include.bronze_loader import BRONZE_TABLES_DICT, ensure_table, load_file, select_new_keys
from include.seeds_loader import ensure_top_cities_table, rebuild_top_cities, capitals_table_exists, fetch_capitals, create_capitals
from include.weather_loader import ensure_weather_table, next_start_date, fetch_hourly, insert_weather
from include.job_log import job_run


@dag(
    start_date=datetime(2026, 12, 1, tz="Asia/Kolkata"),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    default_args={"owner": "data_team", "retries": 2, "retry_delay": duration(minutes=5)},
    params={"run_date": Param(None, type=["null", "string"], format="date")},
    tags=["extract"],
)
def ingest_olist_bronze():
    """Load bronze tables in parallel, then the seed lookups, then the weather."""

    @task
    def load_table(table: str, **context):
        """Load one table's new files and record the outcome in audit.job_runs."""
        spec = BRONZE_TABLES_DICT[table]
        bucket = os.environ["S3_BUCKET_NAME"]
        prefix = os.environ["S3_PREFIX"]
        cutoff = get_cutoff(context["params"]["run_date"]) 
        conn = None
        try:
            s3_hook = S3Hook(aws_conn_id="aws_s3")
            conn = PostgresHook(postgres_conn_id="warehouse_db").get_conn()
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
    def generate_top_order_cities(**context):
        """Rebuild seeds.top_order_cities from bronze and record the outcome."""
        table = "top_order_cities"
        conn = None

        try:
            conn = PostgresHook(postgres_conn_id="warehouse_db").get_conn()
            ensure_top_cities_table(conn)

            with job_run(conn, context, "seeds", table) as counts:
                counts["inserted"], counts["deleted"] = rebuild_top_cities(conn, str(context["ti"].id))
                # raise ValueError("testing the failure path")

        finally:
            if conn is not None:
                conn.close()
        
    @task
    def generate_state_capitals(**context):
        """Create seeds.state_capitals on the first run; skip once it exists."""
        table = "state_capitals"
        conn = None

        try:
            conn = PostgresHook(postgres_conn_id="warehouse_db").get_conn()
            if capitals_table_exists(conn):
                raise AirflowSkipException(f"Table seeds.{table} exists; skipping task.")

            df_capitals = fetch_capitals()
            with job_run(conn, context, "seeds", table) as counts: 
                counts["inserted"] = create_capitals(conn, df_capitals, str(context["ti"].id))
                # raise ValueError("testing the failure path")

        finally:
            if conn is not None:
                conn.close()


    @task(trigger_rule="none_failed")
    def load_weather(**context):
        """Load missing hourly weather for every capital, up to the cutoff + 1 day.

        Runs even when the capitals task is skipped. All capitals load in one
        transaction and are recorded as one row in audit.job_runs.
        """
        table = "weather_observations"
        conn = None
        capitals_df = pd.DataFrame()
        cutoff = get_cutoff(context["params"]["run_date"])

        try:
            conn = PostgresHook(postgres_conn_id="warehouse_db").get_conn()
            ensure_weather_table(conn)

            with conn.cursor() as cursor:
                cursor.execute("""
                    SELECT * FROM seeds.state_capitals
                    ORDER BY state
                """)
                rows = cursor.fetchall()
                columns = [col[0] for col in cursor.description]
                capitals_df = pd.DataFrame(rows, columns=columns)

            with job_run(conn, context, "bronze", table) as counts:
                for row in capitals_df.itertuples(index=False):
                    start_date = next_start_date(conn, row.state)
                    end_date = cutoff + duration(days=1)
                    if start_date > end_date:
                        continue
                    
                    source_key = f"open-meteo/{row.state}/{start_date}_{end_date}"

                    hourly_rows = fetch_hourly(row.latitude, row.longitude, start_date, end_date)   
                    counts["inserted"] += insert_weather(conn, hourly_rows, row.state, row.city, row.latitude, row.longitude, source_key, str(context["ti"].id))
                    # raise ValueError("testing the failure path")
                    
                    # Deliberate delay to stay under open-meteo API rate limit 
                    time.sleep(10)

        finally:
            if conn is not None:
                conn.close()   

    
    #  Triggers parallel instances of this task for all tables in the dict
    bronze = load_table.expand(table=list(BRONZE_TABLES_DICT))
    cities = generate_top_order_cities()
    capitals = generate_state_capitals()
    weather = load_weather()

    bronze >> [cities, capitals] >> weather


ingest_olist_bronze()