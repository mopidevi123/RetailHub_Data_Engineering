SELECT
    p.product_id,
    coalesce(t.product_category_name_english, p.product_category_name, 'unknown') as category,
    p.product_weight_g AS weight_g,
    p.product_length_cm AS length_cm,
    p.product_height_cm AS height_cm,
    p.product_width_cm AS width_cm
FROM {{ source('silver', 'products') }} p
LEFT JOIN {{ source('silver', 'category_translation') }} t
    ON p.product_category_name = t.product_category_name
