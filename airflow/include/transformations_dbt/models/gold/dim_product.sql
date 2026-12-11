{#-
    One row per product. The English category falls back to the Portuguese name
    when the translation seed has no row, so no product ends up without a category.
-#}
with products as (
    select
        p.*,
        coalesce(t.product_category_name_english, p.product_category_name, 'unknown') as category_name_en
    from {{ ref('products') }} as p
    left join {{ ref('product_category_name_translation') }} as t
        on t.product_category_name = p.product_category_name
)

select
    p.product_id,
    p.product_category_name                            as category_name_pt,
    p.category_name_en,
    coalesce(g.category_group, 'Other')                as category_group,
    p.product_name_length,
    p.product_description_length,
    p.product_photos_qty,
    p.product_weight_g,
    p.product_length_cm,
    p.product_height_cm,
    p.product_width_cm,
    p.product_length_cm * p.product_height_cm * p.product_width_cm as product_volume_cm3
from products as p
left join {{ ref('product_category_group') }} as g
    on g.product_category_name_english = p.category_name_en
