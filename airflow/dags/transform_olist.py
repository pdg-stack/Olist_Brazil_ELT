"""Run the dbt project against one environment, one task per dbt step.

Each step is its own task, so a failure stops the run at the right place and the
Airflow UI shows which layer broke. The target (dev, staging or prod) comes from the
`environment` param, which the parent DAG passes down through conf.

Order: seeds -> seed tests -> source freshness -> bronze tests -> silver -> silver tests
       -> silver snapshots -> gold -> gold tests -> gold snapshots

The gold dimension snapshots run last because they read the gold tables, and only
after the gold tests pass, so bad data is never written into the history.
"""

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import Param, dag
from pendulum import datetime, duration

# dbt lives in its own virtual environment inside the image (see airflow/Dockerfile)
DBT = "/usr/local/airflow/dbt_venv/bin/dbt"
PROJECT_DIR = "/usr/local/airflow/include/transformations_dbt"

# The target is a template, so Airflow fills it in from the run's params
TARGET = "--target {{ params.environment }}"

# dbt records every table it builds in audit.job_runs (macros/audit_log.sql). It needs this
# task instance's id for the audit row; the other ids (DAG, task, run, try number) come from
# the AIRFLOW_CTX_* variables that the BashOperator always sets.
AUDIT_ENV = {"AIRFLOW_TI_ID": "{{ ti.id }}"}

SILVER = "path:models/silver"
GOLD = "path:models/gold"

# (task_id, dbt arguments, retries)
# Tests get no retries: a failed test means bad data, and trying again will not fix it.
DBT_STEPS = [
    ("seed", "seed", 2),
    # cautious = only tests whose parents are all seeds; the others need silver to exist
    ("test_seeds", "test --select resource_type:seed --indirect-selection cautious", 0),
    ("source_freshness", "source freshness", 0),
    # No tests are defined on the bronze sources yet, so this step does nothing for now
    ("test_bronze", "test --select source:bronze", 0),
    ("run_silver", f"run --select {SILVER}", 2),
    ("test_silver", f"test --select {SILVER}", 0),
    ("snapshot_silver", "snapshot --select orders_snapshot order_reviews_snapshot", 2),
    ("run_gold", f"run --select {GOLD}", 2),
    ("test_gold", f"test --select {GOLD}", 0),
    ("snapshot_gold", "snapshot --select dim_seller_snapshot dim_product_snapshot", 2),
]


@dag(
    start_date=datetime(2026, 12, 1, tz="Asia/Kolkata"),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    default_args={"owner": "data_team", "retry_delay": duration(minutes=5)},
    params={
        # Not used by dbt itself; declared so the parent's conf is accepted unchanged
        "run_date": Param(None, type=["null", "string"]),
        "environment": Param(
            default="dev",
            type="string",
            enum=["dev", "staging", "prod"],
            title="Target Environment",
            description="Select the environment to deploy or run against.",
        ),
    },
    tags=["transform"],
)
def transform_olist():
    """Run seeds, silver, gold and their tests and snapshots with dbt, in order."""

    previous_task = None
    for task_id, dbt_arguments, retries in DBT_STEPS:
        step = BashOperator(
            task_id=task_id,
            bash_command=(
                f"{DBT} {dbt_arguments} "
                f"--project-dir {PROJECT_DIR} --profiles-dir {PROJECT_DIR} {TARGET}"
            ),
            env=AUDIT_ENV,
            append_env=True,   # keep the container's variables (DBT_POSTGRES_*, PATH) as well
            retries=retries,
        )
        if previous_task:
            previous_task >> step
        previous_task = step


transform_olist()
