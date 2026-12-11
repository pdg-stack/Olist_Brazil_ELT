{#-
    Record every table dbt builds in audit.job_runs, one row per table per Airflow task try,
    just like the ingestion tasks do for bronze.

    Where the Airflow ids come from: transform_olist passes AIRFLOW_TI_ID (the task instance
    id, a uuid) to dbt, and Airflow's BashOperator always sets AIRFLOW_CTX_DAG_ID,
    AIRFLOW_CTX_TASK_ID, AIRFLOW_CTX_DAG_RUN_ID, AIRFLOW_CTX_TRY_NUMBER and
    AIRFLOW_CTX_LOGICAL_DATE. Outside Airflow (for example a dbt run on the laptop)
    AIRFLOW_TI_ID is empty and nothing is written.

    Two writers, one row per table:
    * Silver models (the "sync" strategy) write their own row in the same statement that
      changes the table, so the inserted / updated / deleted counts are exact and commit
      together with the data. See sync_strategy.sql.
    * The on-run-end hook log_results_to_audit writes every other table (seeds, gold,
      snapshots, a silver table's first build) and every failure. It uses
      ON CONFLICT DO NOTHING, so it never replaces a row a model already wrote.

    Row counts by kind of table:
    * silver (sync)            exact inserted / updated / deleted
    * seeds and gold (rebuilt) inserted = rows in the rebuilt table; updated and deleted 0
    * snapshots                inserted = new versions, updated = versions closed, since
                               the transform run started
    * failed tables            0 rows, status 'failed', with dbt's error message
-#}

{% macro audit_context() -%}
    {#- The Airflow ids for the audit row, or none when dbt is not running inside Airflow. -#}
    {%- set ti_id = env_var('AIRFLOW_TI_ID', '') -%}
    {%- if not ti_id -%}
        {{ return(none) }}
    {%- endif -%}
    {{ return({
        'ti_id': ti_id,
        'try_number': env_var('AIRFLOW_CTX_TRY_NUMBER', '1') | int,
        'dag_run_id': env_var('AIRFLOW_CTX_DAG_RUN_ID', ''),
        'job_name': 'airflow_' ~ env_var('AIRFLOW_CTX_DAG_ID', 'dbt') ~ '_' ~ env_var('AIRFLOW_CTX_TASK_ID', 'dbt'),
        'since': env_var('AIRFLOW_CTX_LOGICAL_DATE', ''),
    }) }}
{%- endmacro %}


{% macro sql_text(value) -%}
    {#- A SQL string literal with single quotes escaped. -#}
    '{{ (value | string) | replace("'", "''") }}'
{%- endmacro %}


{% macro audit_insert_sql(ctx, schema, table, status, inserted, updated, deleted, started_at, ended_at, error_message=none) -%}
    {#- One audit.job_runs row. The count and time arguments are SQL expressions. -#}
insert into audit.job_runs
    (task_instance_id, try_number, dag_run_id, job_name, schema_name, table_name, status,
     rows_inserted, rows_updated, rows_deleted, started_at, ended_at, error_message)
select {{ sql_text(ctx.ti_id) }}::uuid, {{ ctx.try_number }}, {{ sql_text(ctx.dag_run_id) }},
       {{ sql_text(ctx.job_name) }}, {{ sql_text(schema) }}, {{ sql_text(table) }}, {{ sql_text(status) }},
       {{ inserted }}, {{ updated }}, {{ deleted }}, {{ started_at }}, {{ ended_at }},
       {{ sql_text(error_message[:2000]) if error_message else 'null' }}
on conflict (task_instance_id, schema_name, table_name) do nothing
{%- endmacro %}


{% macro _timing(result, field) -%}
    {#- The start or end of dbt's "execute" step for a node, as a SQL timestamp. -#}
    {%- for step in result.timing if step.name == 'execute' and step[field] -%}
        {{ return(sql_text(step[field].isoformat()) ~ '::timestamptz') }}
    {%- endfor -%}
    {{ return('now()') }}
{%- endmacro %}


{% macro log_results_to_audit(results) %}
    {#- on-run-end hook: one audit row per seed, model and snapshot that ran (success or error). -#}
    {%- set ctx = audit_context() -%}
    {%- if ctx is none or not execute -%}
        {{ return('select 1') }}
    {%- endif -%}

    {%- set statements = [] -%}
    {%- for result in results
            if result.node.resource_type in ('model', 'seed', 'snapshot')
            and result.status in ('success', 'error') -%}
        {%- set node = result.node -%}
        {%- set relation = api.Relation.create(database=node.database, schema=node.schema, identifier=node.alias) -%}
        {%- set inserted, updated, deleted, error_message = 0, 0, 0, none -%}

        {%- if result.status == 'error' -%}
            {%- set status = 'failed' -%}
            {%- set error_message = result.message or 'dbt reported an error' -%}
        {%- else -%}
            {%- set status = 'success' -%}
            {%- if node.resource_type == 'snapshot' -%}
                {%- if ctx.since -%}
                    {%- set counts = run_query(
                        "select count(*) filter (where dbt_valid_from >= " ~ sql_text(ctx.since) ~ "::timestamptz),"
                        ~ " count(*) filter (where dbt_valid_to >= " ~ sql_text(ctx.since) ~ "::timestamptz)"
                        ~ " from " ~ relation).rows[0] -%}
                    {%- set inserted, updated = counts[0], counts[1] -%}
                {%- endif -%}
            {%- else -%}
                {%- set inserted = run_query("select count(*) from " ~ relation).rows[0][0] -%}
            {%- endif -%}
        {%- endif -%}

        {%- do statements.append(audit_insert_sql(
            ctx, node.schema, node.alias, status, inserted, updated, deleted,
            _timing(result, 'started_at'), _timing(result, 'completed_at'), error_message)) -%}
    {%- endfor -%}

    {{ return(statements | join(';\n') if statements else 'select 1') }}
{% endmacro %}
