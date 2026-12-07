{#-
    br_region(state_column)

    Maps a 2-letter Brazilian state code to its IBGE macro-region. The mapping
    lives in one Jinja dictionary and the CASE expression is generated from it,
    so a change is made in one place.
-#}
{% macro br_region(state_column) -%}
    {%- set regions = {
        'North':      ['AC', 'AM', 'AP', 'PA', 'RO', 'RR', 'TO'],
        'Northeast':  ['AL', 'BA', 'CE', 'MA', 'PB', 'PE', 'PI', 'RN', 'SE'],
        'Central-West': ['DF', 'GO', 'MS', 'MT'],
        'Southeast':  ['ES', 'MG', 'RJ', 'SP'],
        'South':      ['PR', 'RS', 'SC'],
    } -%}
    case
        {%- for region, states in regions.items() %}
        when {{ state_column }} in ({{ "'" ~ states | join("', '") ~ "'" }}) then '{{ region }}'
        {%- endfor %}
        else 'Unknown'
    end
{%- endmacro %}
