{{ config(warn_if='>0', error_if='>50') }}

select
    order_id,
    items_value,
    freight_value,
    payment_value,
    abs(payment_value - (items_value + freight_value)) as diff
from {{ ref('fact_orders') }}
where item_count > 0
  and abs(payment_value - (items_value + freight_value)) > 0.05
