
import os

from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.sdk import Param, dag, task
from airflow.exceptions import AirflowSkipException
import pandas as pd
from pendulum import datetime, duration
import time

from include.helper import get_cutoff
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
    tags=["refresh_superset"],
)
def refresh_superset():
   
    @task
    def refresh_dbx(**context):

        return 

    refresh_dbx()

refresh_superset()