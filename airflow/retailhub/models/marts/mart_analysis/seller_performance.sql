SELECT
    seller_id,
    seller_city,
    seller_state,
    ROUND(SUM(item_total), 2) AS revenue,
    COUNT(DISTINCT order_id) AS orders
FROM {{ ref('obt_orders') }}
WHERE order_status NOT IN ('CANCELED', 'UNAVAILABLE')
GROUP BY seller_id, seller_city, seller_state
ORDER BY revenue DESC
