SELECT
    customer_id,
    customer_unique_id,
    zip_code_prefix,
    city,
    state,
    dbt_valid_from AS customer_since
FROM {{ ref('dim_customer_snapshot') }}
WHERE dbt_valid_to IS NULL