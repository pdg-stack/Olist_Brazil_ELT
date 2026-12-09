{#-
    Does weather on the delivery day relate to late deliveries? One row per
    precipitation band (dry / light / heavy) of the customer's state capital.
    The bands are defined once, in the precip_band macro.
-#}
select
    delivery_day_precipitation_band                 as precipitation_band,
    count(*)                                        as delivered_orders,
    count(*) filter (where is_late)                 as late_orders,
    round(count(*) filter (where is_late)::numeric / nullif(count(*), 0), 4) as late_rate,
    round(avg(delivery_days), 2)                    as avg_delivery_days,
    round(avg(delivery_delay_days), 2)              as avg_delay_days,
    round(avg(avg_review_score), 2)                 as avg_review_score
from {{ ref('fct_orders') }}
where is_delivery_observed
group by 1
