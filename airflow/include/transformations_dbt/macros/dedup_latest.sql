{#-
    dedup_latest(relation, key_columns, order_by)

    Bronze is insert-only, so the same business key can appear more than once
    (for example when a file is reloaded). This keeps ONE row per key: the one
    that sorts first under `order_by`, by default the most recently loaded.

    Postgres has no QUALIFY clause, so we number the rows inside each key and
    keep number 1.

    Example:  {{ dedup_latest(source('bronze', 'orders'), ['order_id']) }}
-#}
{% macro dedup_latest(relation, key_columns, order_by='_created_at desc') -%}
    select * from (
        select
            *,
            row_number() over (
                partition by {{ key_columns | join(', ') }}
                order by {{ order_by }}
            ) as _row_num
        from {{ relation }}
    ) as ranked
    where _row_num = 1
{%- endmacro %}
