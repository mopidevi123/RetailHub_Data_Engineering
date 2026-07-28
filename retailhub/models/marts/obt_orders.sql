SELECT
    f.fact_order_item_id,
    f.order_id,
    f.order_status,

    d.date AS order_date,
    d.year AS order_year,
    d.month AS order_month,
    d.day_of_week AS order_day_of_week,
    d.is_weekend AS order_is_weekend,

    c.customer_id,
    c.customer_unique_id,
    c.city AS customer_city,
    c.state AS customer_state,

    p.product_id,
    p.category AS product_category,

    s.seller_id,
    s.city AS seller_city,
    s.state AS seller_state,

    f.price,
    f.freight_value,
    f.item_total,
    f.order_total_paid,
    f.review_score

FROM {{ ref('fact_order_items') }} f
LEFT JOIN {{ ref('dim_date') }} d ON f.date_id = d.date_id
LEFT JOIN{{ ref('dim_customer_current') }} c ON f.customer_id = c.customer_id
LEFT JOIN {{ ref('dim_product') }} p ON f.product_id = p.product_id
LEFT JOIN {{ ref('dim_seller') }} s ON f.seller_id = s.seller_id
