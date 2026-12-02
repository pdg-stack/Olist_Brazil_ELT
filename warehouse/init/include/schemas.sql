-- Schemas and tables that every analytics database needs.
-- Included by ../01_databases.sql once per database.

CREATE SCHEMA IF NOT EXISTS bronze;
CREATE SCHEMA IF NOT EXISTS seeds;
CREATE SCHEMA IF NOT EXISTS silver;
CREATE SCHEMA IF NOT EXISTS gold;
CREATE SCHEMA IF NOT EXISTS snapshots;
CREATE SCHEMA IF NOT EXISTS audit;

-- One place to investigate job successes and failures. Rows are only ever inserted:
-- each task attempt writes a 'started' row, then a 'success' or 'failed' row.
CREATE TABLE IF NOT EXISTS audit.job_runs (
    task_instance_id uuid        NOT NULL,
    try_number       integer     NOT NULL,
    dag_run_id       text        NOT NULL,
    job_name         text        NOT NULL,   -- airflow_<dag>_<task>
    schema_name      text        NOT NULL,
    table_name       text        NOT NULL,
    status           text        NOT NULL CHECK (status IN ('started', 'success', 'failed')),
    rows_inserted    bigint      NOT NULL DEFAULT 0,
    rows_updated     bigint      NOT NULL DEFAULT 0,
    rows_deleted     bigint      NOT NULL DEFAULT 0,
    started_at       timestamptz NOT NULL,
    ended_at         timestamptz,
    error_message    text,
    db_user          text        NOT NULL DEFAULT current_user,
    created_at       timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (task_instance_id, try_number, schema_name, table_name, status)
);
