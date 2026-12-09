{#- One row per item within an order: the grain for product and seller revenue. -#}
select
    i.order_id,
    i.order_item_id,
    i.product_id,
    i.seller_id,
    o.customer_id,
    o.purchase_date,
    o.order_status,
    o.is_revenue_order,
    o.customer_state,
    s.seller_state,
    o.customer_state <> s.seller_state as is_cross_state,
    i.shipping_limit_date,
    i.price,
    i.freight_value,
    i.price + i.freight_value          as item_total
from {{ ref('order_items') }} as i
inner join {{ ref('fct_orders') }} as o on o.order_id = i.order_id
left join {{ ref('dim_seller') }} as s on s.seller_id = i.seller_id
