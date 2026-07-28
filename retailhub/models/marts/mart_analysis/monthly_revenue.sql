SELECT
    order_year,
    order_month,
    ROUND(SUM(item_total), 2) AS revenue,
    COUNT(DISTINCT order_id) AS orders,
    ROUND(SUM(item_total) / NULLIF(COUNT(DISTINCT order_id), 0), 2) AS avg_order_value
FROM {{ ref('obt_orders') }}
WHERE order_status NOT IN ('CANCELED', 'UNAVAILABLE')
GROUP BY order_year, order_month
ORDER BY order_year, order_month
