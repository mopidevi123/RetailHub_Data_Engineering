with fact_total as (
    select round(sum(f.item_total), 2) as total
    from {{ ref('fact_order_items') }} f
    where f.order_status not in ('CANCELED', 'UNAVAILABLE')
),
mart_total as (
    select round(sum(revenue), 2) as total
    from {{ ref('mart_monthly_revenue') }}
)
select fact_total.total as fact_revenue, mart_total.total as mart_revenue
from fact_total, mart_total
where abs(fact_total.total - mart_total.total) > 0.01
