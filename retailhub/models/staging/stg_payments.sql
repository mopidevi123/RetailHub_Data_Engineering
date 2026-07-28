SELECT
    order_id,
    sum(payment_value) as total_paid,
    max(payment_installments) as max_installments
FROM {{ source('silver', 'payments') }}
GROUP BY order_id