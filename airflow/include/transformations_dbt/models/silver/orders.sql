{{ config(unique_key=['order_id']) }}
{#-
    One row per order_id with real timestamps.

    Delivery dates that lie after the simulated "today" are deliberately KEPT.
    The pipeline replays history, so an order bought on simulated day X already
    carries the real delivery date from the CSV. Gold marks those as "not yet
    observed" instead of blanking them here.
-#}
{%- set timestamp_columns = [
    'order_purchase_timestamp',
    'order_approved_at',
    'order_delivered_carrier_date',
    'order_delivered_customer_date',
    'order_estimated_delivery_date',
] -%}

with latest as (
    {{ dedup_latest(source('bronze', 'orders'), ['order_id']) }}
)

select
    order_id,
    customer_id,
    lower(trim(order_status)) as order_status,
    {%- for column in timestamp_columns %}
    {{ cast_nullable(column, 'timestamp') }}{{ "," if not loop.last }}
    {%- endfor %},
    {{ watermark_columns() }}
from latest
