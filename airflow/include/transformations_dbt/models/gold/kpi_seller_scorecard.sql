{#- One row per seller: sales volume, review score and lateness of their orders. -#}
with seller_orders as (
    select distinct i.seller_id, i.order_id
    from {{ ref('fct_order_items') }} as i
),

seller_quality as (
    select
        so.seller_id,
        count(*)                                           as orders_count,
        round(avg(o.avg_review_score), 2)                  as avg_review_score,
        count(*) filter (where o.is_late)                  as late_orders,
        count(*) filter (where o.is_delivery_observed)     as delivered_orders
    from seller_orders as so
    inner join {{ ref('fct_orders') }} as o on o.order_id = so.order_id
    group by so.seller_id
),

seller_sales as (
    select
        seller_id,
        count(*)                                           as items_sold,
        coalesce(sum(price) filter (where is_revenue_order), 0) as items_revenue
    from {{ ref('fct_order_items') }}
    group by seller_id
)

select
    s.seller_id,
    s.seller_state,
    s.seller_region,
    q.orders_count,
    sales.items_sold,
    sales.items_revenue,
    q.avg_review_score,
    q.late_orders,
    q.delivered_orders,
    round(q.late_orders::numeric / nullif(q.delivered_orders, 0), 4) as late_rate
from {{ ref('dim_seller') }} as s
inner join seller_quality as q on q.seller_id = s.seller_id
inner join seller_sales   as sales on sales.seller_id = s.seller_id
