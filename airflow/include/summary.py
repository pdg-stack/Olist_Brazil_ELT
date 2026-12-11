"""Build the daily pipeline summary email: a status row per layer, and a list of failures.

Where the numbers come from:
* Bronze jobs and row counts: audit.job_runs, for the ingestion child run.
* Silver rows added and updated: the _created_at / _updated_at watermarks, counted since
  the pipeline run started. Silver deletes are not recorded anywhere yet, so they show n/a.
* Seeds and gold: Airflow's task states for the dbt steps. Gold is rebuilt on every run,
  so only its total row count is meaningful.
* Total rows: a count of every table in the layer.

The queries run as the dbt user (DBT_POSTGRES_* variables): it is the only role that can
read every layer. The ingestion role has no access to silver or gold. Everything is read-only.
"""

import os
from html import escape

import psycopg
from psycopg import sql
from include.helper import env_db_mapping

NOT_APPLICABLE = "n/a"
NO_VALUE = "-"

# Layers in medallion order, with the transform_olist tasks that belong to each one.
# Bronze also has the ingestion jobs, which come from audit.job_runs instead.
TRANSFORM_TASKS_BY_LAYER = {
    "seeds": ["seed", "test_seeds"],
    "bronze": ["source_freshness", "test_bronze"],
    "silver": ["run_silver", "test_silver", "snapshot_silver"],
    "gold": ["run_gold", "test_gold", "snapshot_gold"],
}
ALL_TRANSFORM_TASKS = [task for tasks in TRANSFORM_TASKS_BY_LAYER.values() for task in tasks]

# Parent task -> the child DAG it triggers (to explain a failure that has no detail row)
CHILD_DAG_BY_PARENT_TASK = {
    "extract": "ingest_olist_bronze",
    "transform": "transform_olist",
    "refresh_superset": "refresh_superset",
}

MAX_MESSAGE_CHARS = 200


# ---------------------------------------------------------------- reading the database

def _rows_as_dicts(cursor):
    """Turn the cursor's result into a list of {column: value} dicts."""
    columns = [column.name for column in cursor.description]
    return [dict(zip(columns, row)) for row in cursor.fetchall()]


def _list_tables(cursor, schemas):
    """Return [(schema, table)] for the base tables in the given schemas."""
    cursor.execute(
        """SELECT table_schema, table_name FROM information_schema.tables
           WHERE table_schema = ANY(%s) AND table_type = 'BASE TABLE' ORDER BY 1, 2""",
        (list(schemas),),
    )
    return cursor.fetchall()


def count_rows_by_layer(cursor):
    """Return {schema: total rows} for the seeds, bronze, silver and gold schemas."""
    totals = {}
    for schema, table in _list_tables(cursor, TRANSFORM_TASKS_BY_LAYER):
        cursor.execute(sql.SQL("SELECT count(*) FROM {}.{}").format(
            sql.Identifier(schema), sql.Identifier(table)))
        totals[schema] = totals.get(schema, 0) + cursor.fetchone()[0]
    return totals


def latest_bronze_jobs(cursor, ingest_run_id):
    """Return the last attempt per table of the ingestion run, from audit.job_runs.

    Only the latest attempt counts, so a job that failed and then succeeded on a retry
    is reported as a success.
    """
    cursor.execute(
        """SELECT DISTINCT ON (table_name)
                  table_name, job_name, status, try_number, dag_run_id, started_at, ended_at,
                  rows_inserted, rows_updated, rows_deleted, error_message
           FROM audit.job_runs
           WHERE schema_name = 'bronze' AND dag_run_id = %s
           ORDER BY table_name, started_at DESC""",
        (ingest_run_id,),
    )
    return _rows_as_dicts(cursor)


def silver_changes(cursor, run_start):
    """Return (rows added, rows updated) in silver since run_start, using the watermarks."""
    added = updated = 0
    for schema, table in _list_tables(cursor, ["silver"]):
        cursor.execute(
            sql.SQL("""SELECT count(*) FILTER (WHERE _created_at >= %s),
                              count(*) FILTER (WHERE _updated_at >= %s AND _created_at < %s)
                       FROM {}.{}""").format(sql.Identifier(schema), sql.Identifier(table)),
            (run_start, run_start, run_start),
        )
        table_added, table_updated = cursor.fetchone()
        added += table_added
        updated += table_updated
    return added, updated


def read_database_facts(environment, ingest_run_id, run_start):
    """Collect everything the summary needs from the warehouse.

    Returns {"bronze_jobs": [...], "silver_changes": (added, updated), "totals": {...}}.
    Raises if the database cannot be reached; the caller decides how to carry on.
    """
    conn = psycopg.connect(
        host=os.environ["DBT_POSTGRES_HOST"],
        port=os.environ["DBT_POSTGRES_PORT"],
        user=os.environ["DBT_POSTGRES_USER"],
        password=os.environ["DBT_POSTGRES_PASSWORD"],
        dbname=env_db_mapping(environment),
    )
    try:
        with conn.cursor() as cursor:
            return {
                "bronze_jobs": latest_bronze_jobs(cursor, ingest_run_id),
                "silver_changes": silver_changes(cursor, run_start),
                "totals": count_rows_by_layer(cursor),
            }
    finally:
        conn.close()


# ---------------------------------------------------------------- working out the status

def summarise_layers(transform_states, facts):
    """Return one dict per layer: job counts, rows added/updated/deleted, total rows, status.

    transform_states: {task_id: state} of the transform_olist run.
    facts: the dict from read_database_facts (empty if the database was unreachable).
    """
    rows = []
    for layer, tasks in TRANSFORM_TASKS_BY_LAYER.items():
        jobs_ok = jobs_failed = jobs_not_run = 0
        for task in tasks:
            state = transform_states.get(task)
            if state == "success":
                jobs_ok += 1
            elif state == "failed":
                jobs_failed += 1
            else:                        # skipped, upstream_failed, or never created
                jobs_not_run += 1

        added = updated = deleted = NOT_APPLICABLE
        if layer == "bronze":
            jobs = facts.get("bronze_jobs", [])
            if not jobs:
                added = updated = deleted = NO_VALUE   # no ingestion jobs were recorded
            jobs_ok += sum(job["status"] == "success" for job in jobs)
            jobs_failed += sum(job["status"] != "success" for job in jobs)  # 'started' = never finished
            if jobs:
                added = sum(job["rows_inserted"] for job in jobs)
                updated = sum(job["rows_updated"] for job in jobs)
                deleted = sum(job["rows_deleted"] for job in jobs)
        elif layer == "silver" and facts.get("silver_changes"):
            added, updated = facts["silver_changes"]
            deleted = NOT_APPLICABLE       # the sync strategy does not record deletes yet

        if jobs_failed:
            status = "FAILED"
        elif jobs_ok == 0:
            status = "NOT RUN"
        elif jobs_not_run:
            status = "INCOMPLETE"
        else:
            status = "SUCCESS"

        rows.append({
            "layer": layer, "jobs_ok": jobs_ok, "jobs_failed": jobs_failed,
            "jobs_not_run": jobs_not_run, "added": added, "updated": updated,
            "deleted": deleted, "total": facts.get("totals", {}).get(layer, NO_VALUE),
            "status": status,
        })
    return rows


def collect_failures(parent_run_id, parent_states, transform_run_id, transform_states,
                     ingest_run_id, facts, extra_messages=None):
    """Return a list of failure dicts: time, dag, task, try_number, run_id, message.

    Detail (time, try number, error text) exists only for the ingestion jobs, because those
    are the ones recorded in audit.job_runs. For other tasks the row points to the task log.
    extra_messages: {task_id: text} to use instead of the generic message for a parent task.
    """
    extra_messages = extra_messages or {}
    failures = []

    for job in facts.get("bronze_jobs", []):
        if job["status"] != "success":
            failures.append({
                "time": job["ended_at"], "dag": "ingest_olist_bronze",
                "task": job["job_name"].removeprefix("airflow_ingest_olist_bronze_"),
                "try_number": job["try_number"], "run_id": job["dag_run_id"],
                "message": f"[{job['table_name']}] " + (job["error_message"] or "job did not finish"),
            })

    for task in ALL_TRANSFORM_TASKS:
        if transform_states.get(task) == "failed":
            failures.append({
                "time": None, "dag": "transform_olist", "task": task, "try_number": None,
                "run_id": transform_run_id,
                "message": "dbt step failed; see the task log for the failing model or test",
            })

    # A parent task that failed with no detail row above: explain it from the parent side
    explained_dags = {failure["dag"] for failure in failures}
    for task, state in parent_states.items():
        if state != "failed":
            continue
        child_dag = CHILD_DAG_BY_PARENT_TASK.get(task)
        if child_dag in explained_dags:
            continue
        message = extra_messages.get(task) or (
            f"Child DAG '{child_dag}' failed; see its task log" if child_dag
            else "see the task log"
        )
        failures.append({"time": None, "dag": "daily_pipeline", "task": task,
                         "try_number": None, "run_id": parent_run_id, "message": message})
    return failures


# ---------------------------------------------------------------- building the HTML

TABLE_STYLE = "border-collapse:collapse;font-family:Arial,sans-serif;font-size:13px"
CELL_STYLE = "border:1px solid #bbb;padding:4px 8px;text-align:left"
STATUS_COLOURS = {"SUCCESS": "#1a7f37", "FAILED": "#c62828", "INCOMPLETE": "#b26a00", "NOT RUN": "#666666"}


def _format_value(value):
    """Format numbers with thousands separators and times as UTC text."""
    if value is None:
        return NO_VALUE
    if isinstance(value, bool):
        return str(value)
    if isinstance(value, int):
        return f"{value:,}"
    if hasattr(value, "strftime"):
        return value.strftime("%Y-%m-%d %H:%M:%S UTC")
    return str(value)


def _html_table(headers, rows, status_column=None):
    """Render rows (lists of values) as a simple HTML table. Text is escaped."""
    head = "".join(f'<th style="{CELL_STYLE};background:#eee">{escape(h)}</th>' for h in headers)
    body = ""
    for row in rows:
        cells = ""
        for index, value in enumerate(row):
            text = escape(_format_value(value))
            style = CELL_STYLE
            if index == status_column:
                style += f";font-weight:bold;color:{STATUS_COLOURS.get(str(value), '#000')}"
            cells += f'<td style="{style}">{text}</td>'
        body += f"<tr>{cells}</tr>"
    return f'<table style="{TABLE_STYLE}"><tr>{head}</tr>{body}</table>'


def layer_table_html(layer_rows):
    """The status table with one row per layer."""
    headers = ["Layer", "Jobs OK", "Jobs failed", "Not run", "Rows added", "Rows updated",
               "Rows deleted", "Total rows", "Status"]
    rows = [[r["layer"], r["jobs_ok"], r["jobs_failed"], r["jobs_not_run"], r["added"],
             r["updated"], r["deleted"], r["total"], r["status"]] for r in layer_rows]
    return _html_table(headers, rows, status_column=len(headers) - 1)


def failures_table_html(failures):
    """The failures table, or a short note when there are none."""
    if not failures:
        return "<p>No failures.</p>"
    headers = ["Time", "DAG", "Task", "Try", "Run id", "Error"]
    rows = [[f["time"], f["dag"], f["task"], f["try_number"], f["run_id"],
             (f["message"] or "")[:MAX_MESSAGE_CHARS]] for f in failures]
    return _html_table(headers, rows)


def build_email_html(environment, simulated_date, status, layer_rows, failures, notes):
    """Put the pieces together into the email body."""
    notes_html = "".join(f"<li>{escape(note)}</li>" for note in notes)
    return (
        f"<h3>Olist pipeline {escape(status)}: {escape(environment)}, "
        f"simulated date {escape(str(simulated_date))}</h3>"
        f"<h4>Layers</h4>{layer_table_html(layer_rows)}"
        f"<h4>Failures</h4>{failures_table_html(failures)}"
        f"<h4>Notes</h4><ul>{notes_html}</ul>"
    )
