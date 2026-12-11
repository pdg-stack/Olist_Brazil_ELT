{#-
    One row per state per LOCAL calendar day, summarised from the hourly UTC
    observations of the state capital. Orders are in Brazilian local time, so we
    convert each observation to the capital's local date before grouping.
    observed_hours shows how complete a day is (24 = full day; the first and last
    day of the loaded range can be partial).

    All 14 hourly measures are summarised. The aggregation depends on the measure:
    amounts that fall (rain, snow) are summed; levels (temperature, humidity) are
    averaged; hazards (gusts, snow depth) take the maximum. weather_code is a WMO
    category code, so it is never averaged: the highest code is roughly the most
    severe weather of the day.
-#}
with hourly as (
    select
        w.*,
        {{ local_date_from_utc('w.observed_at_utc', 'c.timezone') }} as local_date
    from {{ ref('weather_observations') }} as w
    inner join {{ ref('state_capitals') }} as c
        on c.state = w.state
)

select
    state,
    local_date,
    count(*)                                      as observed_hours,
    -- temperature
    round(avg(temperature_2m), 1)                 as avg_temperature_c,
    max(temperature_2m)                           as max_temperature_c,
    min(temperature_2m)                           as min_temperature_c,
    round(avg(apparent_temperature), 1)           as avg_apparent_temperature_c,
    max(apparent_temperature)                     as max_apparent_temperature_c,
    min(apparent_temperature)                     as min_apparent_temperature_c,
    -- moisture
    round(avg(relative_humidity_2m), 1)           as avg_humidity_pct,
    round(avg(dewpoint_2m), 1)                    as avg_dewpoint_c,
    round(avg(soil_moisture_0_to_7cm), 3)         as avg_soil_moisture_m3_m3,
    -- precipitation
    sum(precipitation)                            as total_precipitation_mm,
    sum(rain)                                     as total_rain_mm,
    sum(snowfall)                                 as total_snowfall_cm,
    max(snow_depth)                               as max_snow_depth_m,
    -- sky and wind
    max(weather_code)::int                        as worst_weather_code,
    round(avg(cloud_cover), 1)                    as avg_cloud_cover_pct,
    round(avg(cloud_cover_low), 1)                as avg_low_cloud_cover_pct,
    round(avg(wind_speed_10m), 1)                 as avg_wind_speed_kmh,
    max(wind_speed_10m)                           as max_wind_speed_kmh,
    max(wind_gusts_10m)                           as max_wind_gust_kmh,
    {{ precip_band('sum(precipitation)') }}       as precipitation_band
from hourly
group by state, local_date
