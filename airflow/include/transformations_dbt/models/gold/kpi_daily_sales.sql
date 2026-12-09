{#-
    One row per purchase day. Revenue counts only orders whose status the
    order_status seed marks as revenue (so canceled orders are excluded).
-#}
select
    d.date_day,
    d.year_month,
    d.is_weekend,
    d.is_holiday,
    d.holiday_type,
    count(o.order_id)                                        as orders_count,
    count(*) filter (where o.is_revenue_order)               as revenue_orders_count,
    coalesce(sum(o.items_price)  filter (where o.is_revenue_order), 0) as items_revenue,
    coalesce(sum(o.freight_value) filter (where o.is_revenue_order), 0) as freight_revenue,
    round(avg(o.order_total) filter (where o.is_revenue_order), 2)      as avg_order_value,
    count(distinct o.customer_unique_id)                     as unique_customers
from {{ ref('dim_date') }} as d
left join {{ ref('fct_orders') }} as o on o.purchase_date = d.date_day
where d.date_day between (select min(purchase_date) from {{ ref('fct_orders') }})
                     and (select max(purchase_date) from {{ ref('fct_orders') }})
group by d.date_day, d.year_month, d.is_weekend, d.is_holiday, d.holiday_type
