"""Build the daily pipeline summary email.

The email has three tables:
1. Layers: one row per schema (seeds, bronze, silver, gold, snapshots) with the number of
   tables, how many succeeded or failed, and the rows added / updated / deleted. All of it
   comes from audit.job_runs, which every task writes one row to per table it touches
   (the ingestion tasks for bronze, dbt for every other schema). Total rows are counted
   from the tables themselves.
2. DAGs and tasks: one row per DAG of this pipeline run (the parent and its three child
   DAGs) with the run state, task counts by state and duration, read from Airflow's REST API.
3. Failures: every failed table (audit.job_runs, with the error) and every failed Airflow
   task that has no failed table to explain it.

The database queries run as the dbt user (DBT_POSTGRES_* variables): it is the only role
that can read every schema. Everything here is read-only.
"""

import os
from datetime import datetime, timezone
from html import escape

import psycopg
from psycopg import sql
from include.helper import env_db_mapping

NO_VALUE = "-"

# Schemas in medallion order, with the transform_olist tasks that belong to each. A failed
# task (for example a failed test) marks its schema as failed even if every table built.
LAYERS = {
    "seeds": ["seed", "test_seeds"],
    "bronze": ["source_freshness", "test_bronze"],
    "silver": ["run_silver", "test_silver"],
    "gold": ["run_gold", "test_gold"],
    "snapshots": ["snapshot_silver", "snapshot_gold"],
}

# Tables that are created once and skipped afterwards on purpose: no audit row is fine
CREATE_ONCE_TABLES = {"bronze": {"state_capitals"}}

# The parent's trigger tasks, the child DAG each starts, and the suffix of the child's run id
CHILD_DAGS = {
    "extract": ("ingest_olist_bronze", "__extract"),
    "transform": ("transform_olist", "__transform"),
    "refresh_superset": ("refresh_superset", "__refresh_superset"),
}
PARENT_DAG = "daily_pipeline"
SUMMARY_TASKS = {"build_summary", "send_summary"}   # still running while the email is built

MAX_MESSAGE_CHARS = 200


def child_run_ids(parent_run_id):
    """Return {dag_id: run id} for the parent run and each child run it triggers."""
    runs = {PARENT_DAG: parent_run_id}
    for dag_id, suffix in CHILD_DAGS.values():
        runs[dag_id] = f"{parent_run_id}{suffix}"
    return runs


# ---------------------------------------------------------------- reading the database

def _rows_as_dicts(cursor):
    """Turn the cursor's result into a list of {column: value} dicts."""
    columns = [column.name for column in cursor.description]
    return [dict(zip(columns, row)) for row in cursor.fetchall()]


def read_database_facts(environment, run_ids):
    """Collect the audit rows of this pipeline run, and the table and row totals per schema.

    run_ids: the child run ids whose tasks write audit rows (ingestion and transformation).
    Only the latest attempt per table counts, so a table that failed and then succeeded on
    a retry is reported as a success.
    Returns {"jobs": [audit rows], "tables": {schema: [names]}, "totals": {schema: rows}}.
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
            cursor.execute(
                """SELECT DISTINCT ON (schema_name, table_name)
                          schema_name, table_name, job_name, status, try_number, dag_run_id,
                          started_at, ended_at, rows_inserted, rows_updated, rows_deleted, error_message
                   FROM audit.job_runs
                   WHERE dag_run_id = ANY(%s)
                   ORDER BY schema_name, table_name, started_at DESC""",
                (list(run_ids),),
            )
            jobs = _rows_as_dicts(cursor)

            cursor.execute(
                """SELECT table_schema, table_name FROM information_schema.tables
                   WHERE table_schema = ANY(%s) AND table_type = 'BASE TABLE' ORDER BY 1, 2""",
                (list(LAYERS),),
            )
            tables = {layer: [] for layer in LAYERS}
            for schema, table in cursor.fetchall():
                tables[schema].append(table)

            totals = {}
            for schema, names in tables.items():
                totals[schema] = 0
                for name in names:
                    cursor.execute(sql.SQL("SELECT count(*) FROM {}.{}").format(
                        sql.Identifier(schema), sql.Identifier(name)))
                    totals[schema] += cursor.fetchone()[0]
        return {"jobs": jobs, "tables": tables, "totals": totals}
    finally:
        conn.close()


# ---------------------------------------------------------------- table 1: layers

def summarise_layers(facts, transform_tasks):
    """Return one dict per schema: table counts, rows changed, total rows and a status.

    facts: from read_database_facts (empty if the database was unreachable).
    transform_tasks: the transform_olist task instances from the Airflow API.
    """
    task_states = {task["task_id"]: task["state"] for task in transform_tasks}
    rows = []
    for layer, layer_tasks in LAYERS.items():
        jobs = [job for job in facts.get("jobs", []) if job["schema_name"] == layer]
        tables = facts.get("tables", {}).get(layer)
        tables_ok = sum(job["status"] == "success" for job in jobs)
        tables_failed = len(jobs) - tables_ok            # 'failed', or 'started' = never finished

        if jobs and layer in CREATE_ONCE_TABLES:
            audited = {job["table_name"] for job in jobs}
            tables_ok += len(CREATE_ONCE_TABLES[layer] & set(tables or []) - audited)

        task_failed = any(task_states.get(task) == "failed" for task in layer_tasks)
        if tables_failed or task_failed:
            status = "FAILED"
        elif tables_ok == 0:
            status = "NOT RUN"
        elif tables is not None and tables_ok < len(tables):
            status = "INCOMPLETE"
        else:
            status = "SUCCESS"

        rows.append({
            "layer": layer,
            "tables": len(tables) if tables is not None else NO_VALUE,
            "ok": tables_ok, "failed": tables_failed,
            "added": sum(job["rows_inserted"] for job in jobs) if jobs else NO_VALUE,
            "updated": sum(job["rows_updated"] for job in jobs) if jobs else NO_VALUE,
            "deleted": sum(job["rows_deleted"] for job in jobs) if jobs else NO_VALUE,
            "total": facts.get("totals", {}).get(layer, NO_VALUE),
            "status": status,
        })
    return rows


# ---------------------------------------------------------------- table 2: DAGs and tasks

def _parse_time(text):
    """Turn an API timestamp such as 2026-12-11T03:20:24.215667Z into a datetime."""
    return datetime.fromisoformat(text.replace("Z", "+00:00")) if text else None


def summarise_dags(airflow):
    """Return one dict per DAG run (parent first, then each child) plus a total row.

    airflow: from airflow_api.read_dag_runs. Each row has the run state, task counts by
    state (success, failed, skipped, not run) and the duration in seconds. The parent's own
    summary tasks are left out, because they are still running while the email is built.
    """
    now = datetime.now(timezone.utc)
    rows = []
    for dag_id in [PARENT_DAG] + [dag for dag, _ in CHILD_DAGS.values()]:
        info = airflow.get(dag_id, {"run": None, "tasks": []})
        run = info["run"]
        tasks = [t for t in info["tasks"] if not (dag_id == PARENT_DAG and t["task_id"] in SUMMARY_TASKS)]
        counts = {"success": 0, "failed": 0, "skipped": 0, "not_run": 0}
        for task in tasks:
            state = task["state"]
            counts[state if state in ("success", "failed", "skipped") else "not_run"] += 1

        if run is None:
            state, seconds = "not triggered", None
        else:
            start = _parse_time(run.get("start_date"))
            end = _parse_time(run.get("end_date")) or now      # the parent is still running
            state = run["state"] if run.get("end_date") or dag_id != PARENT_DAG else "running"
            seconds = (end - start).total_seconds() if start else None
        rows.append({"dag": dag_id, "state": state, **counts, "seconds": seconds})

    children = rows[1:]
    total = {"dag": "All child DAGs",
             "state": ", ".join(f"{sum(r['state'] == s for r in children)} {s}"
                                for s in ("success", "failed", "not triggered")
                                if any(r["state"] == s for r in children)) or NO_VALUE,
             "seconds": rows[0]["seconds"]}                     # wall time of the whole pipeline
    for key in ("success", "failed", "skipped", "not_run"):
        total[key] = sum(r[key] for r in children)
    return rows + [total]


# ---------------------------------------------------------------- table 3: failures

def collect_failures(facts, airflow, extra_messages=None):
    """Return a list of failure dicts: time, dag, task, try_number, run_id, message.

    Failed tables come from audit.job_runs and carry the error text. Failed Airflow tasks
    are added when no failed table already explains them (a failed test, a branch check,
    a task that failed before writing anything). A parent trigger task is left out when
    its child DAG already has a failure listed. extra_messages: {task_id: text}.
    """
    extra_messages = extra_messages or {}
    failures = []
    explained = set()                      # (dag_id, task_id) pairs already listed

    dag_by_suffix = {suffix: dag_id for dag_id, suffix in CHILD_DAGS.values()}
    for job in facts.get("jobs", []):
        if job["status"] == "success":
            continue
        dag_id = next((d for s, d in dag_by_suffix.items() if job["dag_run_id"].endswith(s)), "?")
        task_id = job["job_name"].removeprefix(f"airflow_{dag_id}_")
        failures.append({
            "time": job["ended_at"] or job["started_at"], "dag": dag_id, "task": task_id,
            "try_number": job["try_number"], "run_id": job["dag_run_id"],
            "message": f"[{job['schema_name']}.{job['table_name']}] "
                       + (job["error_message"] or "job did not finish"),
        })
        explained.add((dag_id, task_id))

    children_with_failures = {f["dag"] for f in failures}
    for dag_id, info in airflow.items():
        for task in info["tasks"]:
            if task["state"] != "failed" or (dag_id, task["task_id"]) in explained:
                continue
            if dag_id == PARENT_DAG and task["task_id"] in SUMMARY_TASKS:
                continue                    # still running while the email is built
            if dag_id == PARENT_DAG and task["task_id"] in CHILD_DAGS:
                child = CHILD_DAGS[task["task_id"]][0]
                if child in children_with_failures:
                    continue                # the child's own rows already say what failed
                child_run = (airflow.get(child) or {}).get("run")
                child_state = child_run["state"] if child_run else "not created"
                message = (f"Child DAG '{child}' ended as '{child_state}'"
                           + ("; the parent lost track of it (for example the machine slept)"
                              if child_state == "success" else "; see its task log"))
            else:
                message = "see the task log"
            failures.append({
                "time": _parse_time(task.get("end_date")), "dag": dag_id, "task": task["task_id"],
                "try_number": task.get("try_number"),
                "run_id": task.get("dag_run_id") or info["run"]["dag_run_id"],
                "message": extra_messages.get(task["task_id"], message),
            })
            children_with_failures.add(dag_id)
    return failures


# ---------------------------------------------------------------- building the HTML

TABLE_STYLE = "border-collapse:collapse;font-family:Arial,sans-serif;font-size:13px"
CELL_STYLE = "border:1px solid #bbb;padding:4px 8px;text-align:left"
STATUS_COLOURS = {"SUCCESS": "#1a7f37", "success": "#1a7f37", "FAILED": "#c62828", "failed": "#c62828",
                  "INCOMPLETE": "#b26a00", "running": "#b26a00", "NOT RUN": "#666666",
                  "not triggered": "#666666"}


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


def _format_duration(seconds):
    """Turn seconds into text such as 1h 04m 09s or 3m 12s."""
    if seconds is None:
        return NO_VALUE
    seconds = int(seconds)
    hours, rest = divmod(seconds, 3600)
    minutes, secs = divmod(rest, 60)
    return f"{hours}h {minutes:02d}m {secs:02d}s" if hours else f"{minutes}m {secs:02d}s"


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
    """Table 1: one row per schema."""
    headers = ["Layer", "Tables", "OK", "Failed", "Rows added", "Rows updated",
               "Rows deleted", "Total rows", "Status"]
    rows = [[r["layer"], r["tables"], r["ok"], r["failed"], r["added"], r["updated"],
             r["deleted"], r["total"], r["status"]] for r in layer_rows]
    return _html_table(headers, rows, status_column=len(headers) - 1)


def dag_table_html(dag_rows):
    """Table 2: one row per DAG run, and a total for the child DAGs."""
    headers = ["DAG", "Run state", "Tasks OK", "Tasks failed", "Tasks skipped", "Tasks not run", "Duration"]
    rows = [[r["dag"], r["state"], r["success"], r["failed"], r["skipped"], r["not_run"],
             _format_duration(r["seconds"])] for r in dag_rows]
    return _html_table(headers, rows, status_column=1)


def failures_table_html(failures):
    """Table 3: the failures, or a short note when there are none."""
    if not failures:
        return "<p>No failures.</p>"
    headers = ["Time", "DAG", "Task", "Try", "Run id", "Error"]
    rows = [[f["time"], f["dag"], f["task"], f["try_number"], f["run_id"],
             (f["message"] or "")[:MAX_MESSAGE_CHARS]] for f in failures]
    return _html_table(headers, rows)


def build_email_html(environment, simulated_date, status, layer_rows, dag_rows, failures, notes):
    """Put the pieces together into the email body."""
    notes_html = "".join(f"<li>{escape(note)}</li>" for note in notes)
    return (
        f"<h3>Olist pipeline {escape(status)}: {escape(environment)}, "
        f"simulated date {escape(str(simulated_date))}</h3>"
        f"<h4>Layers (tables)</h4>{layer_table_html(layer_rows)}"
        f"<h4>DAGs and tasks</h4>{dag_table_html(dag_rows)}"
        f"<h4>Failures</h4>{failures_table_html(failures)}"
        f"<h4>Notes</h4><ul>{notes_html}</ul>"
    )
