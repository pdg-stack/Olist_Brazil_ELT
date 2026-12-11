{{ config(unique_key=['zip_code_prefix']) }}
{#-
    One row per zip-code prefix. The raw file has ~1M rows because each prefix is
    listed many times with slightly different coordinates, so we average them.
    City and state vary by spelling/typos, so we take the most common value.
-#}
with typed as (
    select
        lpad(trim(geolocation_zip_code_prefix), 5, '0') as zip_code_prefix,
        {{ cast_nullable('geolocation_lat', 'numeric', alias='lat') }},
        {{ cast_nullable('geolocation_lng', 'numeric', alias='lng') }},
        lower(trim(geolocation_city))                   as city,
        upper(trim(geolocation_state))                  as state
    from {{ source('bronze', 'geolocation') }}
)

select
    zip_code_prefix,
    avg(lat)                                    as latitude,
    avg(lng)                                    as longitude,
    mode() within group (order by city)         as city,
    mode() within group (order by state)        as state,
    count(*)                                    as raw_row_count,
    {{ watermark_columns() }}
from typed
group by zip_code_prefix
