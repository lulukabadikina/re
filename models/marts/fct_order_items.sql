{{ config(
    materialized='incremental',
    incremental_strategy='delete+insert',
    unique_key='order_item_id',
    distributed_by='order_id',
    orientation='column'
) }}
select
    order_item_id,
    order_id,
    product_id,
    customer_id,
    order_date,
    ordered_at,
    order_status,
    quantity,
    unit_price,
    discount_amount,
    gross_amount,
    line_amount,
    is_confirmed
from {{ ref('int_order_items_with_orders') }}
where not is_test_order
{% if is_incremental() %}
  and ordered_at > (select max(ordered_at) from {{ this }})
{% endif %}
