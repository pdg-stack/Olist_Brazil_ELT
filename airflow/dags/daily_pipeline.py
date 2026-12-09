
"""Daily parent DAG: run ingestion, transformation and the dashboard refresh in order.

Each step is its own DAG, started with TriggerDagRunOperator. The parent waits for a
step to finish before starting the next, and fails if a step fails. The environment
(dev, staging or prod) and the run date are passed down to every step through conf;
each child declares the same params, so conf replaces its defaults.

Order: ingest_olist_bronze -> transform_olist -> refresh_superset
"""


from airflow.sdk import Param, dag, task
from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.exceptions import AirflowFailException
from pendulum import datetime, duration
from include.helper import env_git_branch_mapping, get_git_branch



@dag(
    start_date=datetime(2026, 12, 1, tz="Asia/Kolkata"),
    schedule="@daily",
    catchup=False,
    max_active_runs=1,
    default_args={"owner": "data_team", "retries": 2, "retry_delay": duration(minutes=5)},
    params={"run_date": Param(None, type=["null", "string"], format="date"), 
            "environment": Param(
                                default="dev",
                                type="string",
                                enum=["dev", "staging", "prod"],
                                title="Target Environment",
                                description="Select the environment to deploy or run against.",
                            ),
            },
    tags=["parent_etl"],
)
def daily_pipeline():
    """Trigger the ingest, transform and Superset refresh DAGs, one after the other."""

    conf = {
        "environment": "{{ params.environment }}",
        "run_date": "{{ params.run_date or '' }}",   # '' when left blank
    }

    @task(retries=0)
    def check_env_branch(**context):
    
        environment = context["params"]["environment"]
        expected_branch = env_git_branch_mapping(environment)
        actual_branch = get_git_branch()

        if actual_branch != expected_branch:
            raise AirflowFailException(
                f"Environment '{environment}' needs git branch '{expected_branch}', "
                f"but the repository is on '{actual_branch}'"
            )
        

    ingest_olist_bronze = TriggerDagRunOperator(
        task_id="extract",
        trigger_dag_id = "ingest_olist_bronze",
        wait_for_completion = True,
        reset_dag_run=True,
        failed_states=["failed"],
        retries=0,
        conf = conf
    )

    transform_olist = TriggerDagRunOperator(
            task_id="transform",
            trigger_dag_id = "transform_olist",
            wait_for_completion = True,
            reset_dag_run=True,
            failed_states=["failed"],
            retries=0,
            conf = conf     
        )

    refresh_superset = TriggerDagRunOperator(
                
                task_id="refresh_superset",
                trigger_dag_id = "refresh_superset",
                wait_for_completion = True,    
                reset_dag_run=True,
                failed_states=["failed"],
                retries=0,
                conf = conf
            )
    
    check_env_branch() >> ingest_olist_bronze >> transform_olist >> refresh_superset


daily_pipeline()