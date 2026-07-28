WITH bounds AS (
    SELECT MIN(CAST(purchase_ts AS date)) AS min_date,
           MAX(CAST(purchase_ts AS date)) AS max_date
    FROM {{ ref('stg_orders') }}
),
date_spine AS (
    SELECT EXPLODE(SEQUENCE(min_date, max_date, INTERVAL 1 DAY)) AS date
    FROM bounds
)
SELECT
    CAST(DATE_FORMAT(date, 'yyyyMMdd') AS int) AS date_id,
    date,
    YEAR(date)  AS year,
    MONTH(date) AS month,
    DATE_FORMAT(date, 'EEEE') AS day_of_week,
    DAYOFWEEK(date) in (1, 7) AS is_weekend
FROM date_spine