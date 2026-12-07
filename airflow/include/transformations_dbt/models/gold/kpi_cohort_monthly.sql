{#-
    Cohort table for the triangle view: one row per cohort month (first order)
    and month_number (months since then). In Superset use a pivot table with
    cohort_month as rows, month_number as columns and any metric as the value.
-#}
select
    cohort_month,
    month_number,
    activity_month,
    count(*)                                            as cohort_size,
    count(*) filter (where order_count > 0)             as customer_count,
    round(count(*) filter (where order_count > 0)::numeric / count(*), 4) as retention_rate,
    {%- for measure in ['order_count', 'item_count', 'order_amount', 'revenue_amount', 'delayed_orders', 'rated_orders'] %}
    sum({{ measure }})                                  as {{ measure }},
    {%- endfor %}
    -- weighted by rated orders; a plain average of customer averages would be wrong
    round(sum(avg_rating * rated_orders) / nullif(sum(rated_orders), 0), 2) as avg_rating
from {{ ref('kpi_customer_monthly') }}
group by cohort_month, month_number, activity_month
