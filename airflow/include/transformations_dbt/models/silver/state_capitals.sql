{{ config(unique_key=['state']) }}
{#-
    One row per state: its capital, coordinates and IANA time zone. Airflow
    writes every column as text, so latitude and longitude are cast here.
    The time zone is what lets gold convert weather from UTC to local time.
-#}
select
    upper(trim(state))                          as state,
    city_name                                   as capital_name,
    {{ cast_nullable('latitude', 'numeric(9,6)') }},
    {{ cast_nullable('longitude', 'numeric(9,6)') }},
    trim(timezone)                              as timezone,
    {{ watermark_columns() }}
from {{ source('bronze', 'state_capitals') }}
