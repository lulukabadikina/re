{{ config(distributed_replicated=true) }}
select
    c.customer_id,
    c.registered_at,
    c.registration_date,
    c.city,
    c.acquisition_channel,
    co.first_confirmed_order_id,
    co.first_confirmed_at,
    co.last_confirmed_at,
    coalesce(co.confirmed_orders_count, 0)  as confirmed_orders_count,
    coalesce(co.confirmed_revenue, 0)       as confirmed_revenue,
    co.customer_id is not null              as is_buyer
from {{ ref('stg_shop__customers') }} as c
left join {{ ref('int_customer_orders') }} as co
    on co.customer_id = c.customer_id
