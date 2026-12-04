"""Append Olist CSVs from S3 into analytics_dev.bronze, up to the simulated date."""

import os

from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.sdk import Param, dag, task
from pendulum import datetime, duration, parse, today

from include.bronze_loader import ensure_table, load_file, select_new_keys
from include.bronze_tables import TABLES_DICT
from include.job_log import job_run

SHIFT_DAYS = 3290  # 470 whole weeks, so weekdays line up


def get_cutoff(run_date):
    """Return the simulated date for a run date (YYYY-MM-DD), or for today."""
    base = parse(run_date) if run_date else today("Asia/Kolkata")
    return base.subtract(days=SHIFT_DAYS).date()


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
    """Load new Olist files into bronze, one parallel task per table."""

    @task
    def load_table(table: str, **context):
        """Load one table's new files and record the outcome in audit.job_runs."""
        spec = TABLES_DICT[table]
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

    #  Triggers parallel instances of this task for all tables in the dict
    load_table.expand(table=list(TABLES_DICT))   # list(TABLES_DICT)


ingest_olist_bronze()