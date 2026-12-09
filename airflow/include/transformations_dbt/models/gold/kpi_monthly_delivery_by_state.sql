{#-
    Delivery performance per month and customer state. Only deliveries that
    already happened on the simulated clock are counted (is_delivery_observed).
-#}
select
    to_char(purchase_date, 'YYYY-MM')               as year_month,
    customer_state,
    count(*)                                        as delivered_orders,
    count(*) filter (where is_late)                 as late_orders,
    round(count(*) filter (where is_late)::numeric / nullif(count(*), 0), 4) as late_rate,
    round(avg(delivery_days), 2)                    as avg_delivery_days,
    round(avg(delivery_delay_days), 2)              as avg_delay_days,
    round(avg(avg_review_score), 2)                 as avg_review_score
from {{ ref('fct_orders') }}
where is_delivery_observed
group by 1, 2
