WITH ranked_reviews AS (

    SELECT
        order_id,
        review_score,
        review_creation_date,
        ROW_NUMBER() OVER (
            PARTITION BY order_id
            ORDER BY review_creation_date DESC
        ) AS rn
    FROM {{ source('silver', 'reviews') }}

)

SELECT
    order_id,
    review_score
FROM ranked_reviews
WHERE rn = 1