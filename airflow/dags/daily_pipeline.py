
"""Daily parent DAG: run ingestion, transformation and the dashboard refresh in order.

Each step is its own DAG, started with TriggerDagRunOperator. The parent waits for a
step to finish before starting the next, and fails if a step fails. The environment
(dev, staging or prod) and the run date are passed down to every step through conf;
each child declares the same params, so conf replaces its defaults.

Order: ingest_olist_bronze -> transform_olist -> refresh_superset
"""


import os
import json
from airflow.sdk import Param, dag, task
from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.providers.smtp.hooks.smtp import SmtpHook

from airflow.providers.smtp.operators.smtp import EmailOperator
from airflow.exceptions import AirflowFailException

from pendulum import datetime, duration
from include.summary import (ALL_TRANSFORM_TASKS, build_email_html, collect_failures,
                             read_database_facts, summarise_layers)
from include.helper import get_cutoff, env_db_mapping, env_git_branch_mapping, get_git_branch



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

    PIPELINE_TASKS = ["check_env_branch", "extract", "transform", "refresh_superset"]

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
        trigger_run_id = "{{ run_id }}__extract",
        wait_for_completion = True,
        reset_dag_run=True,
        failed_states=["failed"],
        retries=0,
        conf = conf
    )

    transform_olist = TriggerDagRunOperator(
            task_id="transform",
            trigger_dag_id = "transform_olist",
            trigger_run_id = "{{ run_id }}__transform",
            wait_for_completion = True,
            reset_dag_run=True,
            failed_states=["failed"],
            retries=0,
            conf = conf     
        )

    refresh_superset = TriggerDagRunOperator(
                
                task_id="refresh_superset",
                trigger_dag_id = "refresh_superset",
                trigger_run_id = "{{ run_id }}__refresh_superset",
                wait_for_completion = True,    
                reset_dag_run=True,
                failed_states=["failed"],
                retries=0,
                conf = conf
            )

    @task(trigger_rule="all_done", retries=0)
    def build_summary(**context):
        """Work out the run's final status and build the email: a table per layer plus failures."""
        environment = context["params"]["environment"]
        simulated_date = get_cutoff(context["params"]["run_date"])
        run_id = context["run_id"]
        # These are the run ids given to the child runs in the trigger tasks above
        ingest_run_id = f"{run_id}__extract"
        transform_run_id = f"{run_id}__transform"

        def states_of(dag_id, task_ids, dag_run_id):
            """Task states of one DAG run, or {} if that run was never created."""
            try:
                return context["ti"].get_task_states(
                    dag_id=dag_id, task_ids=task_ids, run_ids=[dag_run_id]
                ).get(dag_run_id, {})
            except Exception:
                return {}

        parent_states = states_of(context["dag"].dag_id, PIPELINE_TASKS, run_id)
        transform_states = states_of("transform_olist", ALL_TRANSFORM_TASKS, transform_run_id)
        problems = {task: state for task, state in parent_states.items() if state != "success"}

        notes = [
            "Silver rows added/updated are rows created or changed since this run started; "
            "silver deletes are not tracked yet (n/a).",
            "Gold is rebuilt on every run, so only its total rows are shown.",
            "Time, try and error text exist only for ingestion jobs (audit.job_runs); "
            "for other tasks, open the task log.",
        ]
        try:                                   # the email must still go out if the database is down
            facts = read_database_facts(environment, ingest_run_id, context["dag_run"].start_date)
        except Exception as exc:
            facts = {}
            notes.append(f"Database figures unavailable: {exc}")

        extra_messages = {}
        if parent_states.get("check_env_branch") == "failed":
            try:
                extra_messages["check_env_branch"] = (
                    f"Branch '{get_git_branch()}' is checked out, but environment '{environment}' "
                    f"needs '{env_git_branch_mapping(environment)}' (checked again when this email was built)"
                )
            except Exception:
                pass

        layer_rows = summarise_layers(transform_states, facts)
        failures = collect_failures(run_id, parent_states, transform_run_id, transform_states,
                                    ingest_run_id, facts, extra_messages)
        status = "FAILED" if problems else "SUCCESS"
        html = build_email_html(environment, simulated_date, status, layer_rows, failures, notes)
        return {"status": status, "simulated_date": str(simulated_date), "html": html}


    @task(trigger_rule="all_done", retries =0)
    def send_summary(summary, **context):

        environment = context["params"]["environment"]
        subject = f"Olist pipeline {summary['status']}: {environment} ({summary['simulated_date']})"
        to = json.loads(os.environ["ALERT_EMAIL_IDS"])

        with SmtpHook(smtp_conn_id="smtp_default") as hook:
            hook.send_email_smtp(to=to, subject=subject, html_content=summary["html"])

        if summary["status"] == "FAILED":      # keep the run red after the email has gone out
            raise AirflowFailException("Pipeline failed; summary email sent")
    

    summary = build_summary()
    check_env_branch() >> ingest_olist_bronze >> transform_olist >> refresh_superset >> summary
    send_summary(summary)


daily_pipeline()