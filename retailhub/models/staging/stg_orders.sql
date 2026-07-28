SELECT
    order_id,
    customer_id,
    order_status as status,
    order_purchase_timestamp as purchase_ts,
    order_approved_at as approved_ts,
    order_delivered_customer_date as delivered_ts,
    order_estimated_delivery_date as estimated_delivery_ts
FROM {{ source('silver', 'orders') }}
