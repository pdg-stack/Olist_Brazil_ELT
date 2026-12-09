"""Test DAG: check that Airflow can list and read files in the Olist S3 bucket.

Inputs: the aws_s3 connection (reader keys) plus S3_BUCKET_NAME and S3_PREFIX,
all set in airflow/.env.
Outputs: the file listing and the customers row count in the task log.

Example:
    astro dev run dags test test_s3_dag
"""

import logging
import os
import csv
import io
from airflow.sdk import dag, task
from airflow.providers.amazon.aws.hooks.s3 import S3Hook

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
def test_s3_dag():
    """Manually triggered smoke test for read access to the S3 bucket."""

    # Define tasks
    @task.python
    def s3_file_read(table):
        """List the customers folder in S3 and count the rows in customers.csv.

        Inputs: S3_PREFIX and S3_BUCKET_NAME from the environment.
        Outputs: the number of data rows (header excluded), or 0 if the folder
        holds no files. The listing and the count are written to the task log.
        """

        # This connection ID must match the var name suffix in the env file (AIRFLOW_CONN_AWS_S3), then only will be picked up
        hook = S3Hook(aws_conn_id="aws_s3")
        folder_key = os.environ["S3_PREFIX"] + f"/{table}/"
        bucket_name = os.environ["S3_BUCKET_NAME"]
        logger = logging.getLogger(__name__)

        # 1. List one table's prefix
        keys = hook.list_keys(bucket_name=bucket_name, prefix= folder_key) or []
        # Filter out zero-byte folder markers ending with '/'
        file_keys = [k for k in keys if (not k.endswith("/") and k.endswith(".csv"))]
        if not file_keys:
            logger.warning("No files found in s3://%s/%s", bucket_name, folder_key)
            return 0
        else:
            logger.info("Found %d files: %s", len(file_keys), file_keys)

        
        # 2. read each file in that folder
        for key in file_keys:
            content = hook.read_key(
                key= key,
                bucket_name = bucket_name
            )

            # 3. Parse CSV and log row count (subtracting header row)
            reader = csv.reader(io.StringIO(content))
            header = next(reader, None)
            row_count = sum(1 for _ in reader) if header is not None else 0

            logger.info("File s3://%s/%s has %d data rows.", bucket_name, key, row_count)

    s3_file_read(table = "orders")


# Instantiate the Dag
test_s3_dag()
