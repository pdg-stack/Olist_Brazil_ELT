{#-
    One row per customer_id (an order-level id). Use customer_unique_id to count
    real people. Region and map coordinates are added for dashboards.
-#}
select
    c.customer_id,
    c.customer_unique_id,
    c.customer_city,
    c.customer_state,
    {{ br_region('c.customer_state') }} as customer_region,
    c.customer_zip_code_prefix,
    g.latitude  as customer_latitude,
    g.longitude as customer_longitude
from {{ ref('customers') }} as c
left join {{ ref('geolocation') }} as g
    on g.zip_code_prefix = c.customer_zip_code_prefix
