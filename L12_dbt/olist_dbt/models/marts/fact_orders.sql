-- TODO (step 6): Grain = ONE ROW PER ORDER.
-- Join stg_olist__orders with int_order_items_summary and int_order_payments_summary (left joins!)
-- Columns expected by _marts.yml and the singular test:
--   order_id, customer_key, order_date_key (yyyymmdd int), order_status, purchased_at, approved_at,
--   delivered_to_customer_at, estimated_delivery_at,
--   item_count, seller_count, items_value, freight_value, payment_value (coalesce to 0),
--   payment_count, main_payment_type, max_installments,
--   delivery_days  (numeric: (delivered - purchased) in days, null if not delivered),
--   is_late        (delivered date > estimated date + var('late_threshold_days'); null if not delivered)
-- Why must items and payments be aggregated BEFORE joining? (checkpoint question 3)
select
    o.order_id,
    o.customer_id                                                              as customer_key,
    to_char(o.purchased_at, 'YYYYMMDD')::int                                   as order_date_key,
    o.order_status,
    o.purchased_at,
    o.approved_at,
    o.delivered_to_customer_at,
    o.estimated_delivery_at,
    coalesce(i.item_count, 0)                                                  as item_count,
    coalesce(i.seller_count, 0)                                                as seller_count,
    coalesce(i.items_value, 0)                                                 as items_value,
    coalesce(i.freight_value, 0)                                               as freight_value,
    coalesce(p.payment_value, 0)                                               as payment_value,
    coalesce(p.payment_count, 0)                                               as payment_count,
    p.main_payment_type,
    coalesce(p.max_installments, 0)                                            as max_installments,
    case
        when o.delivered_to_customer_at is not null
        then round((extract(epoch from (o.delivered_to_customer_at - o.purchased_at)) / 86400.0)::numeric, 2)
    end                                                                        as delivery_days,
    case
        when o.delivered_to_customer_at is not null
        then o.delivered_to_customer_at::date > (o.estimated_delivery_at::date + {{ var('late_threshold_days') }})
    end                                                                        as is_late
from {{ ref('stg_olist__orders') }} o
left join {{ ref('int_order_items_summary') }} i
    on o.order_id = i.order_id
left join {{ ref('int_order_payments_summary') }} p
    on o.order_id = p.order_id

