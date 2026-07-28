SELECT
    product_category,
    ROUND(SUM(item_total), 2) AS revenue,
    COUNT(DISTINCT order_id) AS orders,
    ROUND(AVG(review_score), 2) AS avg_review_score
FROM {{ ref('obt_orders') }}
WHERE order_status NOT IN ('CANCELED', 'UNAVAILABLE')
GROUP BY product_category
ORDER BY revenue DESC
