SELECT
    review_score,
    COUNT(*) AS review_count,
    ROUND(COUNT(*) * 100.0 / SUM(COUNT(*)) OVER (), 2) AS pct_of_total
FROM {{ ref('fact_order_items') }}
WHERE review_score IS NOT NULL
GROUP BY review_score
ORDER BY review_score
