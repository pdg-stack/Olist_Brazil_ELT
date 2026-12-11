{#-
    local_date_from_utc(utc_timestamp_column, timezone_column)

    Weather is stored in UTC, orders in Brazilian local time. Converting a UTC
    timestamp to the local calendar date lets the two be joined on "same day".
    Postgres: `ts AT TIME ZONE 'UTC'` marks a plain timestamp as UTC, and a second
    AT TIME ZONE converts it into the local clock.
-#}
{% macro local_date_from_utc(utc_timestamp_column, timezone_column) -%}
    ((({{ utc_timestamp_column }} at time zone 'UTC') at time zone {{ timezone_column }})::date)
{%- endmacro %}
