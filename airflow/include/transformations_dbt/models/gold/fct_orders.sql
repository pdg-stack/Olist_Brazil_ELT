{#-
    One row per order (grain). Items, payments and reviews are summed up BEFORE
    joining, because an order has many of each. Joining the raw tables would
    repeat the order row and inflate every total (a fan-out).

    Simulated clock: delivery dates in the source are real, so some lie after the
    latest purchase we have loaded. "data_as_of_ts" is that latest purchase time.
    A delivery counts as OBSERVED only if it happened on or before it; delay
    metrics and delivery-day weather exist only for observed deliveries.

    Weather is also summarised over two windows of days (both observed only):
      transit_*       purchase day through delivery day
      delay_window_*  estimated delivery date through the day BEFORE delivery,
                      so it has values only for late orders
    Longer windows naturally collect more total rain. When comparing orders,
    prefer the daily maximum, or heavy_rain_days divided by weather_days.
-#}
{%- set weather_windows = {
    'transit': 'true',
    'delay_window': 'w.local_date >= e.order_estimated_delivery_date::date and w.local_date < e.order_delivered_customer_date::date',
} %}
{%- set window_measures = [
    'weather_days', 'precipitation_mm', 'max_daily_precipitation_mm',
    'heavy_rain_days', 'max_wind_gust_kmh',
] %}
with as_of as (
    select max(order_purchase_timestamp) as data_as_of_ts
    from {{ ref('orders') }}
),

items as (
    select
        order_id,
        count(*)                    as items_count,
        count(distinct seller_id)   as sellers_count,
        sum(price)                  as items_price,
        sum(freight_value)          as freight_value
    from {{ ref('order_items') }}
    group by order_id
),

payments as (
    select
        order_id,
        count(*)                                  as payments_count,
        sum(payment_value)                        as payment_total,
        max(payment_installments)                 as max_installments,
        string_agg(distinct payment_type, ', ' order by payment_type) as payment_types
    from {{ ref('order_payments') }}
    group by order_id
),

reviews as (
    select
        order_id,
        count(*)                                  as reviews_count,
        round(avg(review_score), 2)               as avg_review_score,
        (array_agg(review_score order by review_answer_timestamp desc nulls last))[1] as latest_review_score
    from {{ ref('order_reviews') }}
    group by order_id
),

base as (
    select
        o.order_id,
        o.customer_id,
        c.customer_unique_id,
        c.customer_state,
        c.customer_region,
        o.order_status,
        s.funnel_stage,
        s.is_final               as is_final_status,
        s.counts_as_revenue      as is_revenue_order,
        o.order_purchase_timestamp,
        o.order_purchase_timestamp::date  as purchase_date,
        o.order_approved_at,
        o.order_delivered_carrier_date,
        o.order_delivered_customer_date,
        o.order_estimated_delivery_date,
        a.data_as_of_ts,
        (o.order_delivered_customer_date is not null
            and o.order_delivered_customer_date <= a.data_as_of_ts) as is_delivery_observed
    from {{ ref('orders') }} as o
    cross join as_of as a
    left join {{ ref('dim_customer') }} as c on c.customer_id = o.customer_id
    left join {{ ref('order_status') }} as s on s.order_status = o.order_status
),

enriched as (
    select
        b.*,
        case when b.is_delivery_observed
             then round((extract(epoch from b.order_delivered_customer_date - b.order_purchase_timestamp) / 86400)::numeric, 2)
        end as delivery_days,
        case when b.is_delivery_observed
             then b.order_delivered_customer_date::date - b.order_estimated_delivery_date::date
        end as delivery_delay_days
    from base as b
),

-- one row per order per day in transit, joined to that day's weather, then summed
window_weather as (
    select
        e.order_id
        {%- for name, condition in weather_windows.items() %},
        nullif(count(*) filter (where {{ condition }}), 0)               as {{ name }}_weather_days,
        sum(w.total_precipitation_mm) filter (where {{ condition }})     as {{ name }}_precipitation_mm,
        max(w.total_precipitation_mm) filter (where {{ condition }})     as {{ name }}_max_daily_precipitation_mm,
        case when count(*) filter (where {{ condition }}) > 0
             then count(*) filter (where ({{ condition }}) and w.precipitation_band = 'heavy')
        end                                                              as {{ name }}_heavy_rain_days,
        max(w.max_wind_gust_kmh) filter (where {{ condition }})          as {{ name }}_max_wind_gust_kmh
        {%- endfor %}
    from enriched as e
    cross join lateral generate_series(
        e.purchase_date::timestamp,
        e.order_delivered_customer_date::date::timestamp,
        interval '1 day'
    ) as days (day_ts)
    inner join {{ ref('fct_weather_daily') }} as w
        on w.state = e.customer_state and w.local_date = days.day_ts::date
    where e.is_delivery_observed
    group by e.order_id
)

select
    e.order_id,
    e.customer_id,
    e.customer_unique_id,
    e.customer_state,
    e.customer_region,
    e.order_status,
    e.funnel_stage,
    e.is_final_status,
    e.is_revenue_order,
    e.purchase_date,
    e.order_purchase_timestamp,
    e.order_approved_at,
    e.order_delivered_carrier_date,
    e.order_delivered_customer_date,
    e.order_estimated_delivery_date,
    e.data_as_of_ts,
    e.is_delivery_observed,
    e.delivery_days,
    e.delivery_delay_days,
    case when e.is_delivery_observed then e.delivery_delay_days > 0 end as is_late,
    coalesce(i.items_count, 0)     as items_count,
    coalesce(i.sellers_count, 0)   as sellers_count,
    coalesce(i.items_price, 0)     as items_price,
    coalesce(i.freight_value, 0)   as freight_value,
    coalesce(i.items_price, 0) + coalesce(i.freight_value, 0) as order_total,
    coalesce(p.payments_count, 0)  as payments_count,
    coalesce(p.payment_total, 0)   as payment_total,
    p.max_installments,
    p.payment_types,
    coalesce(r.reviews_count, 0)   as reviews_count,
    r.avg_review_score,
    r.latest_review_score,
    -- weather in the customer's state capital, on the purchase day and the delivery day
    wp.avg_temperature_c           as purchase_day_avg_temperature_c,
    wp.total_precipitation_mm      as purchase_day_precipitation_mm,
    wd.avg_temperature_c           as delivery_day_avg_temperature_c,
    wd.total_precipitation_mm      as delivery_day_precipitation_mm,
    wd.max_wind_gust_kmh           as delivery_day_max_wind_gust_kmh,
    -- 'unknown' = delivered, but no weather rows loaded for that day yet
    case when e.is_delivery_observed then coalesce(wd.precipitation_band, 'unknown') end
                                   as delivery_day_precipitation_band
    /* weather across the whole transit, and across the overdue days only */
    {%- for name in weather_windows %}
    {%- for measure in window_measures %},
    ww.{{ name }}_{{ measure }}
    {%- endfor %}
    {%- endfor %}
from enriched as e
left join window_weather as ww on ww.order_id = e.order_id
left join items    as i on i.order_id = e.order_id
left join payments as p on p.order_id = e.order_id
left join reviews  as r on r.order_id = e.order_id
left join {{ ref('fct_weather_daily') }} as wp
    on wp.state = e.customer_state and wp.local_date = e.purchase_date
left join {{ ref('fct_weather_daily') }} as wd
    on wd.state = e.customer_state
   and wd.local_date = e.order_delivered_customer_date::date
   and e.is_delivery_observed
