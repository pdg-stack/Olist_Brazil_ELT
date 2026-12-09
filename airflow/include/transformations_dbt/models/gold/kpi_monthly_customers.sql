{#-
    New versus returning customers per month. A "customer" is a real person
    (customer_unique_id), not the per-order customer_id.
-#}
with first_order as (
    select customer_unique_id, min(purchase_date) as first_purchase_date
    from {{ ref('fct_orders') }}
    group by customer_unique_id
),

monthly as (
    select
        to_char(o.purchase_date, 'YYYY-MM') as year_month,
        o.customer_unique_id,
        bool_or(o.purchase_date = f.first_purchase_date) as is_first_order_month
    from {{ ref('fct_orders') }} as o
    inner join first_order as f on f.customer_unique_id = o.customer_unique_id
    group by 1, 2
)

select
    year_month,
    count(*)                                       as active_customers,
    count(*) filter (where is_first_order_month)   as new_customers,
    count(*) filter (where not is_first_order_month) as returning_customers
from monthly
group by year_month
