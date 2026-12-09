{{ config(unique_key=['order_id', 'order_item_id']) }}
{#- One row per item within an order: (order_id, order_item_id). -#}
with latest as (
    {{ dedup_latest(source('bronze', 'order_items'), ['order_id', 'order_item_id']) }}
)

select
    order_id,
    {{ cast_nullable('order_item_id', 'integer') }},
    product_id,
    seller_id,
    {{ cast_nullable('shipping_limit_date', 'timestamp') }},
    {{ cast_nullable('price', 'numeric(12,2)') }},
    {{ cast_nullable('freight_value', 'numeric(12,2)') }},
    {{ watermark_columns() }}
from latest
