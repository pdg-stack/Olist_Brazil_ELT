{#- One row per seller, with region and map coordinates. -#}
select
    s.seller_id,
    s.seller_city,
    s.seller_state,
    {{ br_region('s.seller_state') }} as seller_region,
    s.seller_zip_code_prefix,
    g.latitude  as seller_latitude,
    g.longitude as seller_longitude
from {{ ref('sellers') }} as s
left join {{ ref('geolocation') }} as g
    on g.zip_code_prefix = s.seller_zip_code_prefix
