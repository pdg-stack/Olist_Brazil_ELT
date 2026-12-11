{{ config(unique_key=['product_id']) }}
{#-
    One row per product_id. The source headers misspell "length" as "lenght";
    we fix the names here so nothing downstream has to know about the typo.
-#}
{%- set numeric_columns = [
    'product_weight_g',
    'product_length_cm',
    'product_height_cm',
    'product_width_cm',
] -%}


with latest as (
    {{ dedup_latest(source('bronze', 'products'), ['product_id']) }}
)

select
    product_id,
    {{ cast_nullable('product_category_name', 'text') }},
    {{ cast_nullable('product_name_lenght', 'integer', alias='product_name_length') }},
    {{ cast_nullable('product_description_lenght', 'integer', alias='product_description_length') }},
    {{ cast_nullable('product_photos_qty', 'integer') }},
    {%- for column in numeric_columns %}
    {{ cast_nullable(column, 'numeric') }}{{ "," if not loop.last }}
    {%- endfor %},
    {{ watermark_columns() }}
from latest
