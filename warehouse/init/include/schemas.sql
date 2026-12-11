-- Schemas and tables that every analytics database needs.
-- Included by ../01_databases.sql once per database.

CREATE SCHEMA IF NOT EXISTS bronze;
CREATE SCHEMA IF NOT EXISTS seeds;
CREATE SCHEMA IF NOT EXISTS silver;
CREATE SCHEMA IF NOT EXISTS gold;
CREATE SCHEMA IF NOT EXISTS snapshots;
CREATE SCHEMA IF NOT EXISTS audit;

-- One place to investigate job successes and failures: one row per task run and table.
-- The row is inserted as 'started' and updated to 'success' or 'failed'.
CREATE TABLE IF NOT EXISTS audit.job_runs (
    task_instance_id uuid        NOT NULL,
    try_number       integer     NOT NULL,
    dag_run_id       text        NOT NULL,
    job_name         text        NOT NULL,   -- airflow_<dag>_<task>
    schema_name      text        NOT NULL,
    table_name       text        NOT NULL,
    status           text        NOT NULL DEFAULT 'started'
                                 CHECK (status IN ('started', 'success', 'failed')),
    rows_inserted    bigint      NOT NULL DEFAULT 0,
    rows_updated     bigint      NOT NULL DEFAULT 0,
    rows_deleted     bigint      NOT NULL DEFAULT 0,
    started_at       timestamptz NOT NULL,
    ended_at         timestamptz,
    error_message    text,
    db_user          text        NOT NULL DEFAULT current_user,
    _created_at      timestamptz NOT NULL DEFAULT clock_timestamp(),
    _updated_at      timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (task_instance_id, schema_name, table_name)
);

-- The database sets _updated_at, so no job can forget to.
-- clock_timestamp() is the real time; now() would give the start of the transaction.
CREATE OR REPLACE FUNCTION audit.set_updated_at() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    NEW._updated_at := clock_timestamp();
    RETURN NEW;
END;
$$;

CREATE OR REPLACE TRIGGER job_runs_set_updated_at
BEFORE UPDATE ON audit.job_runs
FOR EACH ROW EXECUTE FUNCTION audit.set_updated_at();
