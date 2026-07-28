SELECT
    customer_unique_id,
    COUNT(DISTINCT order_id) AS total_orders,
    ROUND(SUM(item_total), 2) AS lifetime_value
FROM {{ ref('obt_orders') }}
WHERE order_status NOT IN ('CANCELED', 'UNAVAILABLE')
GROUP BY customer_unique_id
ORDER BY lifetime_value DESC