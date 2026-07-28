SELECT
    CONCAT(oi.order_id, '-', oi.order_item_id) AS fact_order_item_id,
    oi.order_id,
    oi.order_item_id,
    o.customer_id,
    oi.product_id,
    oi.seller_id,
    CAST(date_format(cast(o.purchase_ts AS date), 'yyyyMMdd') AS int) as date_id,
    o.status AS order_status,
    oi.price,
    oi.freight_value,
    oi.item_total,
    p.total_paid AS order_total_paid,
    r.review_score
FROM {{ ref('stg_order_items') }} oi
INNER JOIN {{ ref('stg_orders') }} o ON oi.order_id = o.order_id
LEFT JOIN {{ ref('stg_payments') }} p ON oi.order_id = p.order_id
LEFT JOIN {{ ref('stg_reviews') }} r ON oi.order_id = r.order_id
