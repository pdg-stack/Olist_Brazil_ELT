{#- One row per payment within an order. -#}
select
    p.order_id,
    p.payment_sequential,
    p.payment_type,
    t.is_prepaid,
    t.is_instant_settlement,
    p.payment_installments,
    p.payment_value,
    o.purchase_date,
    o.customer_state,
    o.order_status
from {{ ref('order_payments') }} as p
inner join {{ ref('fct_orders') }} as o on o.order_id = p.order_id
left join {{ ref('payment_type') }} as t on t.payment_type = p.payment_type
