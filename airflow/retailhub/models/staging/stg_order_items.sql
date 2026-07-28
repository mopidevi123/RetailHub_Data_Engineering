SELECT
    order_id,
    order_item_id,
    product_id,
    seller_id,
    price,
    freight_value,
    round(price + freight_value, 2) as item_total
FROM {{ source('silver', 'order_items') }}