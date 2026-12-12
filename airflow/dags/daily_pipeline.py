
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
from include.airflow_api import read_dag_runs
from include.summary import (build_email_html, child_run_ids, collect_failures, read_database_facts,
                             summarise_dags, summarise_layers)
from include.helper import get_cutoff, env_db_mapping, env_git_branch_mapping, get_git_branch



@dag(
    start_date=datetime(2026, 12, 1, tz="Asia/Kolkata"),
    schedule="@daily",
    catchup=False,
    max_active_runs=1,
    default_args={"owner": "data_team", "retries": 2, "retry_delay": duration(minutes=5)},
    params={"run_date": Param(None, type=["null", "string"], format="date"), 
            "environment": Param(
                                default="prod",   # the scheduled run uses this; it needs the main branch checked out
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
        """Work out the run's final status and build the email.

        Tables per layer come from audit.job_runs; DAG and task figures come from Airflow's
        REST API. Either source can be down: the email still goes out, with a note.
        """
        environment = context["params"]["environment"]
        simulated_date = get_cutoff(context["params"]["run_date"])
        run_id = context["run_id"]
        runs = child_run_ids(run_id)         # the run ids given to the child runs above

        notes = [
            "Layers: every task writes one audit.job_runs row per table it touches; only the "
            "latest attempt per table counts.",
            "Silver changes are exact (inserted, updated, deleted). Seeds and gold are rebuilt, so "
            "'added' is the size of the rebuilt table. Snapshot 'added' is new versions and "
            "'updated' is versions closed.",
            "DAG durations run from start to end; the pipeline's total is its time so far.",
        ]

        try:                                   # the email must still go out if Airflow's API is down
            airflow = read_dag_runs(runs)
        except Exception as exc:
            airflow = {}
            notes.append(f"Airflow run details unavailable: {exc}")

        parent_tasks = airflow.get("daily_pipeline", {}).get("tasks", [])
        if parent_tasks:
            parent_states = {t["task_id"]: t["state"] for t in parent_tasks}
        else:                                  # fall back to the Task SDK for the parent's states
            parent_states = context["ti"].get_task_states(
                dag_id=context["dag"].dag_id, task_ids=PIPELINE_TASKS, run_ids=[run_id]
            ).get(run_id, {})
        problems = {t: s for t, s in parent_states.items() if t in PIPELINE_TASKS and s != "success"}

        try:                                   # the email must still go out if the database is down
            facts = read_database_facts(environment, [runs["ingest_olist_bronze"], runs["transform_olist"]])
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

        layer_rows = summarise_layers(facts, airflow.get("transform_olist", {}).get("tasks", []))
        dag_rows = summarise_dags(airflow)
        failures = collect_failures(facts, airflow, extra_messages)
        status = "FAILED" if problems else "SUCCESS"
        html = build_email_html(environment, simulated_date, status, layer_rows, dag_rows, failures, notes)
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