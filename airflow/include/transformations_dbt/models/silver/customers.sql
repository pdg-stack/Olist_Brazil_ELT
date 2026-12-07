{{ config(unique_key=['customer_id']) }}
{#- One row per customer_id. In Olist customer_id is created per ORDER; the real person is customer_unique_id. -#}
with latest as (
    {{ dedup_latest(source('bronze', 'customers'), ['customer_id']) }}
)

select
    customer_id,
    customer_unique_id,
    lpad(trim(customer_zip_code_prefix), 5, '0') as customer_zip_code_prefix,   -- keep leading zeros
    lower(trim(customer_city))                   as customer_city,
    upper(trim(customer_state))                  as customer_state,
    {{ watermark_columns() }}
from latest
