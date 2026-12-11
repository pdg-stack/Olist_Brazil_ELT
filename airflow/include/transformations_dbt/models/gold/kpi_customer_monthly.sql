{#-
    Retention base table. One row per customer per month (grain), from the month
    of their first order (month_number 0) to the latest month loaded. A customer
    is a real person (customer_unique_id), not the per-order customer_id.

    Months with no order are kept with zeros: without those rows, "did not come
    back" would be invisible. The latest month is usually incomplete.
-#}
with orders as (
    select
        *,
        date_trunc('month', purchase_date)::date as order_month
    from {{ ref('fct_orders') }}
),

cohorts as (
    select customer_unique_id, min(order_month) as cohort_month
    from orders
    group by customer_unique_id
),

-- month spine taken from the date dimension, cut off at the latest order
months as (
    select distinct date_trunc('month', date_day)::date as activity_month
    from {{ ref('dim_date') }}
    where date_day <= (select max(purchase_date) from orders)
),

spine as (
    select c.customer_unique_id, c.cohort_month, m.activity_month
    from cohorts as c
    inner join months as m on m.activity_month >= c.cohort_month
),

activity as (
    select
        customer_unique_id,
        order_month,
        count(*)                                                   as order_count,
        sum(items_count)                                           as item_count,
        sum(order_total)                                           as order_amount,
        coalesce(sum(order_total) filter (where is_revenue_order), 0) as revenue_amount,
        count(*) filter (where is_late)                            as delayed_orders,
        count(avg_review_score)                                    as rated_orders,
        avg(avg_review_score)                                      as avg_rating
    from orders
    group by customer_unique_id, order_month
)

select
    s.customer_unique_id,
    s.cohort_month,
    s.activity_month,
    (
        (extract(year from s.activity_month) - extract(year from s.cohort_month)) * 12
        + extract(month from s.activity_month) - extract(month from s.cohort_month)
    )::int                              as month_number,
    {%- for measure in ['order_count', 'item_count', 'order_amount', 'revenue_amount', 'delayed_orders', 'rated_orders'] %}
    coalesce(a.{{ measure }}, 0)        as {{ measure }},
    {%- endfor %}
    a.avg_rating                        -- stays null when there is nothing to rate
from spine as s
left join activity as a
    on a.customer_unique_id = s.customer_unique_id
   and a.order_month = s.activity_month
