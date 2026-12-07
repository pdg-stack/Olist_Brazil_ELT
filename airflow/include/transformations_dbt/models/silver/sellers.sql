{{ config(unique_key=['seller_id']) }}
{#- One row per seller_id. -#}
with latest as (
    {{ dedup_latest(source('bronze', 'sellers'), ['seller_id']) }}
)

select
    seller_id,
    lpad(trim(seller_zip_code_prefix), 5, '0') as seller_zip_code_prefix,
    lower(trim(seller_city))                   as seller_city,
    upper(trim(seller_state))                  as seller_state,
    {{ watermark_columns() }}
from latest
