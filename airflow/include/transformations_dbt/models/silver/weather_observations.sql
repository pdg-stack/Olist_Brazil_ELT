{{ config(unique_key=['state', 'observed_at_utc']) }}
{#-
    One row per state capital per hour. observed_at arrives as text in UTC, such
    as '2017-03-05T14:00'. The 14 numeric measures are cast in a loop so adding a
    variable only needs one more name in the list.
-#}
{%- set measures = [
    'temperature_2m', 'relative_humidity_2m', 'dewpoint_2m', 'apparent_temperature',
    'precipitation', 'rain', 'snowfall', 'snow_depth', 'weather_code',
    'cloud_cover', 'cloud_cover_low', 'wind_speed_10m', 'wind_gusts_10m',
    'soil_moisture_0_to_7cm',
] -%}

with latest as (
    {{ dedup_latest(source('bronze', 'weather_observations'), ['state', 'observed_at']) }}
)

select
    upper(trim(state))                        as state,
    {{ cast_nullable('observed_at', 'timestamp', alias='observed_at_utc') }},
    {%- for measure in measures %}
    {{ cast_nullable(measure, 'numeric') }}{{ "," if not loop.last }}
    {%- endfor %},
    {{ watermark_columns() }}
from latest
