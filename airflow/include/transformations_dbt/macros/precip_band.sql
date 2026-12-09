{#-
    precip_band(column)

    Buckets total daily precipitation (mm) into dry / light / heavy. The cut-offs
    are set at the top of the macro so they can be tuned in one place.
-#}
{% macro precip_band(column) -%}
    {%- set light_from_mm = 1 -%}
    {%- set heavy_from_mm = 10 -%}
    case
        when {{ column }} is null then 'unknown'
        when {{ column }} < {{ light_from_mm }} then 'dry'
        when {{ column }} < {{ heavy_from_mm }} then 'light'
        else 'heavy'
    end
{%- endmacro %}
