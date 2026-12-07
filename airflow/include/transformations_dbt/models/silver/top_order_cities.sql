{{ config(unique_key=['state', 'city']) }}
with orders as (
    {{ dedup_latest(source('bronze', 'orders'), ['order_id']) }}
),

customers as (
    {{ dedup_latest(source('bronze', 'customers'), ['customer_id']) }}
)


select state, city, order_count, ROUND(order_count::numeric  / grand_total * 100, 2) as order_share_pct,
    {{ watermark_columns() }}
                        from 
                        (
                        select *,
                        SUM(order_count) OVER (ORDER BY order_count DESC, state, city) AS running_total,
                        SUM(order_count) OVER () AS grand_total
                        from 
                        (SELECT 
                        upper(trim(c.customer_state)) as state , lower(trim(c.customer_city)) as city,
                        count(o.order_id)::integer as order_count
                        FROM orders as o
                        LEFT JOIN customers as c ON o.customer_id = c.customer_id
                        WHERE nullif(trim(c.customer_city), '') is NOT NULL and nullif(trim(c.customer_state), '') is NOT NULL
                        group by 1,2
                        order by 3 desc
                        ))
                        where running_total - order_count < 0.75 * grand_total