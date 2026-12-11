{#-
    Keeping silver in step with bronze, with honest watermarks.

    watermark_columns()
        Added to every silver model. On insert both columns get the current time.

    get_incremental_sync_sql(arg_dict)
        The custom incremental strategy "sync" (dbt calls it by this name). The
        model's query returns the FULL current picture; this applies only the
        differences to the existing table:
          1. delete rows whose key no longer appears
          2. update rows whose values changed (_updated_at moves, _created_at stays)
          3. insert new keys
        Unchanged rows are not touched, so their watermarks stay true.

        Safety: if the query returns no rows at all, nothing is deleted. An empty
        result is far more likely to be a broken load than a real mass delete.

        The three changes run as ONE statement (data-modifying CTEs). They touch
        different rows, and all three see the table as it was before the statement,
        so the result is the same as running them one after another. Each returns
        one row per row it changed, which gives exact counts. When dbt runs inside
        Airflow, the same statement writes those counts to audit.job_runs (see
        audit_log.sql), so the audit row commits together with the data.
-#}
{% macro watermark_columns() -%}
    now() as _created_at,
    now() as _updated_at
{%- endmacro %}


{% macro get_incremental_sync_sql(arg_dict) %}
    {%- set target = arg_dict['target_relation'] -%}
    {%- set source = arg_dict['temp_relation'] -%}

    {%- set keys = arg_dict['unique_key'] -%}
    {%- if not keys -%}
        {{ exceptions.raise_compiler_error("The sync strategy needs a unique_key") }}
    {%- endif -%}
    {%- if keys is string -%}{%- set keys = [keys] -%}{%- endif -%}

    {%- set columns = arg_dict['dest_columns'] | map(attribute='name') | list -%}
    {%- set value_columns = [] -%}
    {%- for column in columns if column not in keys and column not in ['_created_at', '_updated_at'] -%}
        {%- do value_columns.append(column) -%}
    {%- endfor -%}

    {%- set key_match -%}
        {%- for key in keys -%}t.{{ key }} = s.{{ key }}{{ " and " if not loop.last }}{%- endfor -%}
    {%- endset %}

    -- temp tables are never auto-analysed, and the planner needs row estimates
    analyze {{ source }};

    with deleted as (
        delete from {{ target }} as t
        where exists (select 1 from {{ source }})
          and not exists (select 1 from {{ source }} as s where {{ key_match }})
        returning 1
    ),
    updated as (
        update {{ target }} as t
        set
            {%- for column in value_columns %}
            {{ column }} = s.{{ column }},
            {%- endfor %}
            _updated_at = s._updated_at
        from {{ source }} as s
        where {{ key_match }}
          and row({% for column in value_columns %}t.{{ column }}{{ ", " if not loop.last }}{% endfor %})
              is distinct from
              row({% for column in value_columns %}s.{{ column }}{{ ", " if not loop.last }}{% endfor %})
        returning 1
    ),
    inserted as (
        insert into {{ target }} ({{ columns | join(', ') }})
        select {{ columns | join(', ') }}
        from {{ source }} as s
        where not exists (select 1 from {{ target }} as t where {{ key_match }})
        returning 1
    )
    {%- set ctx = audit_context() %}
    {%- if ctx is not none %}
    {{ audit_insert_sql(ctx, target.schema, target.identifier, 'success',
                        '(select count(*) from inserted)', '(select count(*) from updated)',
                        '(select count(*) from deleted)', 'now()', 'clock_timestamp()') }}
    {%- else %}
    -- not running inside Airflow: nothing to audit, but the changes above still run
    select (select count(*) from inserted) as rows_inserted,
           (select count(*) from updated)  as rows_updated,
           (select count(*) from deleted)  as rows_deleted
    {%- endif %}
{% endmacro %}
