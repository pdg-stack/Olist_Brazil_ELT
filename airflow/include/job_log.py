"""Record each task's work on a table in audit.job_runs."""

from contextlib import contextmanager

@contextmanager
def job_run(conn, context, schema, table, partial_commits=False):
    """Wrap one task's changes to a table with an audit row.

    Inserts a 'started' row and commits it, then yields a dict of change counts
    for the caller to fill in. On success the changes and the 'success' status
    are committed together. On an exception the uncommitted changes are rolled
    back, the row is marked 'failed' and the exception is raised again.

    partial_commits: set True when the caller commits after each unit of work
    (for example one weather capital) and adds to the counts only after that
    commit. A failure then reports the counts of the work that really was kept,
    instead of zero.

    Example:
        with job_run(conn, context, "bronze", "orders") as counts:
            counts["inserted"] = load_rows(conn)
    """
    change_counts = {"inserted": 0, "updated": 0, "deleted": 0}
    
    # insert 'started' row and then commit
    _insert_started(conn, context, schema, table)
    conn.commit()

    try:
        # with-block execution continues inside an Airflow task
        # change_counts is handed over to the 'as' variable
        yield change_counts

        # if with-block execution is without exception 
        # insert 'success' row
        _close_row(conn, context, schema, table, 'success', change_counts)
        conn.commit()

    except Exception as exc:
        # if there's any execption in the with-block
                
        conn.rollback()
        # insert 'failed' row: zero counts, unless earlier work was already committed
        no_changes = {"inserted": 0, "updated": 0, "deleted": 0}   # rolled back
        reported = change_counts if partial_commits else no_changes
        _close_row(conn, context, schema, table, 'failed', reported, error_message=str(exc)[:2000])
        conn.commit()
        raise


def _insert_started(conn, context, schema, table):
    """Insert the 'started' audit row for this task instance and table. No commit."""
    ti = context["ti"]
    task_instance_id = str(ti.id)
    try_number = ti.try_number
    job_name = "airflow_" + ti.dag_id + "_" + ti.task_id
    dag_run_id = context["run_id"]

    # status defaults to 'started'
    INSERT_SQL = """
    INSERT INTO audit.job_runs
        (task_instance_id, try_number, dag_run_id, job_name, schema_name, table_name, started_at)
    VALUES (%s, %s, %s, %s, %s, %s, clock_timestamp())
    """

    with conn.cursor() as cursor:
        cursor.execute(INSERT_SQL, (task_instance_id, try_number, dag_run_id, job_name, schema, table))


def _close_row(conn, context, schema, table, status, counts, error_message=None):
    """Set the final status, counts and end time on the audit row. No commit.

    Raises RuntimeError unless exactly one row is updated.
    """
    # This is for both success and failed status, same row is updated and _updated_at is set automatically
    CLOSE_SQL = """
        UPDATE audit.job_runs
        SET status = %s, rows_inserted = %s, rows_updated = %s, rows_deleted = %s,
            error_message = %s, ended_at = clock_timestamp()
        WHERE task_instance_id = %s AND schema_name = %s AND table_name = %s
    """

    task_instance_id = context["ti"].id
    params = (status, counts["inserted"], counts["updated"], counts["deleted"],
              error_message, task_instance_id, schema, table)
    
    with conn.cursor() as cursor:
        cursor.execute(CLOSE_SQL, params)
        if cursor.rowcount != 1:
            raise RuntimeError(f"No audit row found for {schema}.{table}")

    


