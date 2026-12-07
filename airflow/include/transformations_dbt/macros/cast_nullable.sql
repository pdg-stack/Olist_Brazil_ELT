{#-
    cast_nullable(column, data_type)

    Bronze stores every value as text, and an empty cell can arrive as '' instead
    of NULL. A plain ::numeric cast would fail on '', so we trim the text, turn
    '' into NULL, and only then cast. The output column keeps the input's name.

    Example:  {{ cast_nullable('price', 'numeric(12,2)') }}
              -> nullif(trim(price), '')::numeric(12,2) as price
-#}
{% macro cast_nullable(column, data_type, alias=none) -%}
    nullif(trim({{ column }}), '')::{{ data_type }} as {{ alias or column }}
{%- endmacro %}
