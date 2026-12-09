{{ config(unique_key=['order_id', 'payment_sequential']) }}
{#- One row per payment within an order: (order_id, payment_sequential). -#}
with latest as (
    {{ dedup_latest(source('bronze', 'order_payments'), ['order_id', 'payment_sequential']) }}
)

select
    order_id,
    {{ cast_nullable('payment_sequential', 'integer') }},
    lower(trim(payment_type)) as payment_type,
    {{ cast_nullable('payment_installments', 'integer') }},
    {{ cast_nullable('payment_value', 'numeric(12,2)') }},
    {{ watermark_columns() }}
from latest
